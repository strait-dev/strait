package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"unicode/utf8"

	"strait/internal/domain"
	"strait/internal/httputil"

	"github.com/getsentry/sentry-go"
)

type redactedHTTPDispatchError struct {
	message string
	err     error
}

func (e *redactedHTTPDispatchError) Error() string {
	return e.message
}

func (e *redactedHTTPDispatchError) Unwrap() error {
	return e.err
}

func (e *Executor) dispatchToEndpoint(ctx context.Context, endpointURL string, run *domain.JobRun, extraHeaders map[string]string) (json.RawMessage, error) {
	recordDispatchPayloadBytes(ctx, dispatchModeHTTP, len(run.Payload))
	req, err := newDispatchRequest(ctx, endpointURL, run, extraHeaders)
	if err != nil {
		return nil, err
	}

	resp, err := e.httpClient.Do(req)
	if err != nil {
		if e.metrics != nil {
			e.metrics.DispatchErrors.Add(ctx, 1)
		}
		recordDispatchAttemptWithClass(ctx, dispatchModeHTTP, dispatchOutcomeError, classifyError(err))
		return nil, &redactedHTTPDispatchError{
			message: "http dispatch: " + httputil.SanitizeHTTPClientError(err),
			err:     err,
		}
	}
	defer resp.Body.Close()
	return readDispatchResponse(ctx, resp)
}

// maxEndpointErrorBodyBytes caps the response body an EndpointError keeps. The
// reader still drains up to the response limit, but a multi-megabyte error page
// is never held on the error.
const maxEndpointErrorBodyBytes = 4096

func readDispatchResponse(ctx context.Context, resp *http.Response) (json.RawMessage, error) {
	recordDispatchResponseStatus(ctx, dispatchModeHTTP, resp.StatusCode)

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)-2))
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		endpointErr := &domain.EndpointError{StatusCode: resp.StatusCode, Body: string(truncateBytes(respBody, maxEndpointErrorBodyBytes))}
		recordDispatchAttemptWithClass(ctx, dispatchModeHTTP, dispatchOutcomeError, classifyError(endpointErr))
		return nil, endpointErr
	}
	recordDispatchAttempt(ctx, dispatchModeHTTP, dispatchOutcomeSuccess)

	if len(respBody) == 0 {
		return nil, nil
	}
	return normalizeDispatchResult(respBody), nil
}

func newDispatchRequest(ctx context.Context, endpointURL string, run *domain.JobRun, extraHeaders map[string]string) (*http.Request, error) {
	var body io.Reader
	if len(run.Payload) > 0 {
		body = bytes.NewReader(run.Payload)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpointURL, body)
	if err != nil {
		return nil, fmt.Errorf("build request: invalid endpoint URL")
	}

	// Extra headers (secrets, token, signature) go first so the headers Strait
	// owns are written last and always win: no secret name or metadata value can
	// replace the run identity or the content type.
	for key, value := range extraHeaders {
		req.Header.Set(key, value)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Run-ID", run.ID)
	req.Header.Set("X-Job-ID", run.JobID)
	req.Header.Set("X-Attempt", strconv.Itoa(run.Attempt))
	addRunTraceHeaders(req.Header, run.Metadata)
	return req, nil
}

func truncateBytes(b []byte, limit int) []byte {
	if len(b) <= limit {
		return b
	}
	return b[:limit]
}

func addRunTraceHeaders(headers http.Header, metadata map[string]string) {
	if tp, ok := metadata[domain.RunMetadataTraceParent]; ok && tp != "" {
		headers.Set("Traceparent", tp)
		if ts, ok := metadata[domain.RunMetadataTraceState]; ok && ts != "" {
			headers.Set("Tracestate", ts)
		}
	}
	if traceparent, ok := metadata[domain.RunMetadataSentryTrace]; ok && traceparent != "" {
		headers.Set(sentry.SentryTraceHeader, traceparent)
		if baggage, ok := metadata[domain.RunMetadataSentryBaggage]; ok && baggage != "" {
			headers.Set(sentry.SentryBaggageHeader, baggage)
		}
	}
}

// normalizeDispatchResult turns a response body into the stored result. A body
// that is valid UTF-8 and valid JSON is kept as is. Anything else becomes a JSON
// string; bytes that are not valid UTF-8 are replaced by U+FFFD, so a result is
// always valid UTF-8 and never half-parsed JSON.
func normalizeDispatchResult(body []byte) json.RawMessage {
	if utf8.Valid(body) && json.Valid(body) {
		return json.RawMessage(body)
	}
	encoded, err := json.Marshal(string(body))
	if err != nil {
		return nil
	}
	return json.RawMessage(encoded)
}
