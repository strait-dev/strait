package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/getsentry/sentry-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/store"
	"strait/internal/telemetry"
)

const (
	// HeaderIdempotencyKey carries Options.Key on every HTTP call.
	HeaderIdempotencyKey = "Strait-Idempotency-Key"
	// HeaderSignature and HeaderTimestamp carry the request signature.
	HeaderSignature = "X-Strait-Signature"
	HeaderTimestamp = "X-Strait-Timestamp"
	// HeaderRunToken carries the token the endpoint calls back with.
	HeaderRunToken = "X-Run-Token"

	// HeaderDeadline carries Options.Deadline in DeadlineFormat.
	HeaderDeadline = "Strait-Deadline"
	// DeadlineFormat is RFC 3339 in UTC, to the millisecond.
	DeadlineFormat = "2006-01-02T15:04:05.000Z"

	// DeclaredErrorContentType marks the body of an error answer as a domain.DeclaredError.
	DeclaredErrorContentType = "application/vnd.strait.error+json"

	// ValueRefContentType marks a body as a domain.ValueRef in place of the value: the payload of a
	// call, or the output of a 2xx answer.
	ValueRefContentType = "application/vnd.strait.value-ref+json"

	// MaxResponseBytes is the largest answer an HTTP target may send. A longer
	// one fails the attempt; it is never cut and stored.
	MaxResponseBytes = 1 << 20

	// MaxErrorBodyBytes caps the response body a TargetRejectedError keeps.
	MaxErrorBodyBytes = 4096
)

var _ Target = (*HTTPTarget)(nil)

// HTTPTarget calls one customer HTTP endpoint.
type HTTPTarget struct {
	// Client sends the request. NewHTTPClient builds the guarded one; a client
	// with no transport is refused rather than sent through net/http's default.
	Client *http.Client
	URL    string
	// SigningSecret is the opened endpoint signing secret. A call without one is
	// refused, so an endpoint can always verify what it receives.
	SigningSecret string
	// RunTokenKey signs the run token. A call without one is refused.
	RunTokenKey string
	// RunTokenExpiresAt is when the run token stops being accepted.
	RunTokenExpiresAt time.Time
	// Header holds job secrets and resume headers. Strait's own headers are
	// written after them and always win.
	Header map[string]string
}

// Send signs payload and POSTs it once. Redirects are answers, not directions.
func (t *HTTPTarget) Send(ctx context.Context, payload []byte, opts Options) (result Result, err error) {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		ctx = store.ContextWithRunTrace(ctx, opts.Metadata)
	}
	ctx, span := telemetry.StartSpan(ctx, telemetry.SpanDispatchHTTP, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(
		attribute.String(telemetry.SpanKeyRunID, opts.RunID),
		attribute.String(telemetry.SpanKeyJobID, opts.JobID),
		attribute.Int(telemetry.SpanKeyAttempt, opts.Attempt),
	))
	defer func() {
		if result.StatusCode != 0 {
			span.SetAttributes(attribute.Int(telemetry.SpanKeyStatusCode, result.StatusCode))
		}
		telemetry.FailSpan(span, err)
		span.End()
	}()

	if opts.PayloadRef != nil {
		encoded, err := json.Marshal(opts.PayloadRef)
		if err != nil {
			return Result{}, &SetupError{Permanent: true, Err: err}
		}
		payload = encoded
	}
	if t.Client == nil || t.Client.Transport == nil {
		// net/http would use http.DefaultTransport, which has no SSRF guard.
		return Result{}, &SetupError{Permanent: true, Err: ErrNoHTTPTransport}
	}
	req, err := t.newRequest(ctx, payload, opts)
	if err != nil {
		return Result{}, err
	}

	resp, err := t.Client.Do(req)
	if err != nil {
		return Result{}, newTransportError(err)
	}
	defer resp.Body.Close()
	return readResponse(resp)
}

func (t *HTTPTarget) newRequest(ctx context.Context, payload []byte, opts Options) (*http.Request, error) {
	if t.SigningSecret == "" {
		return nil, &SetupError{Permanent: true, Err: ErrNoSigningSecret}
	}
	token, err := newRunToken(t.RunTokenKey, opts, t.RunTokenExpiresAt)
	if err != nil {
		return nil, err
	}

	var body io.Reader
	if len(payload) > 0 {
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.URL, body)
	if err != nil {
		// The parse error quotes the URL, which may hold a token.
		return nil, &transportError{kind: ErrTargetUnreachable, message: "build request: invalid endpoint URL", cause: ErrTargetUnreachable}
	}

	// Job headers go first so the headers Strait owns are written last and
	// always win: no secret name or metadata value can replace the run
	// identity, the key, or the signature.
	for key, value := range t.Header {
		req.Header.Set(key, value)
	}
	req.Header.Set("Content-Type", "application/json")
	if opts.PayloadRef != nil {
		req.Header.Set("Content-Type", ValueRefContentType)
	}
	// The signature covers the run id as the header has it. The run token and the key are opaque to the endpoint and
	// keep the UUID.
	runID := publicid.Encode(domain.IDPrefixRun, opts.RunID)
	req.Header.Set("X-Run-Id", runID)
	req.Header.Set("X-Job-Id", publicid.Encode(domain.IDPrefixJob, opts.JobID))
	req.Header.Set("X-Attempt", strconv.Itoa(opts.Attempt))
	req.Header.Set(HeaderIdempotencyKey, opts.Key)
	if opts.Deadline.IsZero() {
		// No job secret may stand in for a deadline the call does not have.
		req.Header.Del(HeaderDeadline)
	} else {
		req.Header.Set(HeaderDeadline, opts.Deadline.UTC().Format(DeadlineFormat))
	}
	req.Header.Set(HeaderRunToken, token)
	timestamp := strconv.FormatInt(time.Now().UTC().Unix(), 10)
	req.Header.Set(HeaderTimestamp, timestamp)
	req.Header.Set(HeaderSignature, straitcrypto.SignRequest([]byte(t.SigningSecret), timestamp, runID, payload))
	addTraceHeaders(ctx, req.Header, opts.Metadata)
	return req, nil
}

func readResponse(resp *http.Response) (Result, error) {
	result := Result{StatusCode: resp.StatusCode}

	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBytes+1))
	if err != nil {
		return result, newReadError(err)
	}

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		rejected := &TargetRejectedError{
			Status:     resp.StatusCode,
			Body:       string(body[:min(len(body), MaxErrorBodyBytes)]),
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
			Declared:   readDeclaredError(resp.Header, body),
		}
		if rejected.Declared != nil && rejected.Declared.RetryAfterMs > 0 {
			rejected.RetryAfter = rejected.Declared.RetryAfter()
		}
		return result, rejected
	}
	if len(body) > MaxResponseBytes {
		return result, &TargetRejectedError{Status: resp.StatusCode, Reason: ErrResponseTooLarge}
	}
	if hasMediaType(resp.Header, ValueRefContentType) {
		ref, err := domain.ParseValueRef(body)
		if err != nil {
			return result, fmt.Errorf("%w: %w", ErrBadReference, err)
		}
		result.OutputRef = &ref
		return result, nil
	}
	if len(body) > 0 {
		result.Output = NormalizeResult(body)
	}
	return result, nil
}

// readDeclaredError returns the typed error of an error answer, or nil. A document that cannot be
// read declares nothing, so the status decides as it does for any other answer.
func readDeclaredError(header http.Header, body []byte) *domain.DeclaredError {
	if !hasMediaType(header, DeclaredErrorContentType) || len(body) > MaxResponseBytes {
		return nil
	}
	declared, err := domain.ParseDeclaredError(body)
	if err != nil {
		slog.Warn("endpoint answered with an unreadable declared error", "error", err)
		return nil
	}
	return declared
}

func hasMediaType(header http.Header, want string) bool {
	mediaType, _, err := mime.ParseMediaType(header.Get("Content-Type"))
	return err == nil && mediaType == want
}

func newReadError(err error) error {
	message := "read response: " + err.Error()
	return &transportError{kind: transportKind(err, message), message: message, cause: err}
}

// NormalizeResult turns a response body into the stored result. A body that is
// valid UTF-8 and valid JSON is kept as is. Anything else becomes a JSON string;
// bytes that are not valid UTF-8 are replaced by U+FFFD, so a result is always
// valid UTF-8 and never half-parsed JSON.
func NormalizeResult(body []byte) json.RawMessage {
	if utf8.Valid(body) && json.Valid(body) {
		return json.RawMessage(body)
	}
	encoded, err := json.Marshal(string(body))
	if err != nil {
		return nil
	}
	return json.RawMessage(encoded)
}

// addTraceHeaders sends the span of the call, which is in the trace of the run, so
// what the customer does is under the call and not under the request that created
// the run. The Sentry trace is the one stored with the run. No other metadata
// becomes a header.
func addTraceHeaders(ctx context.Context, headers http.Header, metadata map[string]string) {
	store.SetTraceHeaders(ctx, headers)
	if traceparent, ok := metadata[domain.RunMetadataSentryTrace]; ok && traceparent != "" {
		headers.Set(sentry.SentryTraceHeader, traceparent)
		if baggage, ok := metadata[domain.RunMetadataSentryBaggage]; ok && baggage != "" {
			headers.Set(sentry.SentryBaggageHeader, baggage)
		}
	}
}
