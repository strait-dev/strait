package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/getsentry/sentry-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
)

const (
	// HeaderIdempotencyKey carries Options.Key on every HTTP call.
	HeaderIdempotencyKey = "Strait-Idempotency-Key"
	// HeaderSignature and HeaderTimestamp carry the request signature.
	HeaderSignature = "X-Strait-Signature"
	HeaderTimestamp = "X-Strait-Timestamp"
	// HeaderRunToken carries the token the endpoint calls back with.
	HeaderRunToken = "X-Run-Token"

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
	ctx, span := otel.Tracer("strait").Start(ctx, "dispatch.http")
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()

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
	req.Header.Set("X-Run-Id", opts.RunID)
	req.Header.Set("X-Job-Id", opts.JobID)
	req.Header.Set("X-Attempt", strconv.Itoa(opts.Attempt))
	req.Header.Set(HeaderIdempotencyKey, opts.Key)
	req.Header.Set(HeaderRunToken, token)
	timestamp := strconv.FormatInt(time.Now().UTC().Unix(), 10)
	req.Header.Set(HeaderTimestamp, timestamp)
	req.Header.Set(HeaderSignature, straitcrypto.SignRequest([]byte(t.SigningSecret), timestamp, opts.RunID, payload))
	addTraceHeaders(req.Header, opts.Metadata)
	return req, nil
}

func readResponse(resp *http.Response) (Result, error) {
	result := Result{StatusCode: resp.StatusCode}

	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBytes+1))
	if err != nil {
		return result, newReadError(err)
	}

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return result, &TargetRejectedError{
			Status:     resp.StatusCode,
			Body:       string(body[:min(len(body), MaxErrorBodyBytes)]),
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
		}
	}
	if len(body) > MaxResponseBytes {
		return result, &TargetRejectedError{Status: resp.StatusCode, Reason: ErrResponseTooLarge}
	}
	if len(body) > 0 {
		result.Output = NormalizeResult(body)
	}
	return result, nil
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

// addTraceHeaders forwards the trace context carried with the run. No other
// metadata becomes a header.
func addTraceHeaders(headers http.Header, metadata map[string]string) {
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
