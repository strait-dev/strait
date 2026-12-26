package dispatch

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"strait/internal/domain"
	"strait/internal/httputil"
)

var (
	// ErrCallTimedOut reports a call that ran out of time, whether while
	// connecting, waiting for the answer, or reading it.
	ErrCallTimedOut = errors.New("dispatch: call timed out")
	// ErrTargetUnreachable reports a target that could not be reached or that
	// went away before it answered.
	ErrTargetUnreachable = errors.New("dispatch: target unreachable")
	// ErrTargetBlocked reports a target the SSRF guard refused. Nothing was sent.
	ErrTargetBlocked = errors.New("dispatch: target blocked")
	// ErrNoWorkerAvailable reports that no connected worker can take the call.
	// Nothing was sent, so the run stays queued and no attempt is spent.
	ErrNoWorkerAvailable = errors.New("dispatch: no worker available")
	// ErrNoWorkerForJob is ErrNoWorkerAvailable where workers of the queue have room and none of
	// them takes the job, so asking again at once is of no use.
	ErrNoWorkerForJob = fmt.Errorf("%w for the job", ErrNoWorkerAvailable)
	// ErrCallNotSent reports a call that was offered to workers, or should have been, and reached none.
	// It costs no attempt, unless the database stays away for longer than the executor tries to write that
	// the run waits. Asking again at once would most likely end the same way.
	ErrCallNotSent = errors.New("dispatch: the call reached no worker")
	// ErrCallRequeued is ErrTargetUnreachable for a worker whose loss already sent the run back
	// to the queue. The caller has nothing left to move.
	ErrCallRequeued = fmt.Errorf("%w, and its run was requeued", ErrTargetUnreachable)
	// ErrWorkerLost is ErrTargetUnreachable for a worker that went away after it was sent the call.
	ErrWorkerLost = fmt.Errorf("%w, its worker left before it answered", ErrTargetUnreachable)
	// ErrBadResult reports an answer whose output the result schema rejects.
	ErrBadResult = errors.New("dispatch: result does not match the result schema")
	// ErrUnstorableResult reports an answer that the database cannot hold, such as one with a NUL
	// character. What wraps it says why.
	ErrUnstorableResult = errors.New("dispatch: the answer cannot be stored")
	// ErrBadReference reports an answer with a reference that names no value the run may give as its
	// result.
	ErrBadReference = errors.New("dispatch: the value the result refers to cannot be used")

	// ErrResponseTooLarge is the reason of a TargetRejectedError for an answer
	// over MaxResponseBytes.
	ErrResponseTooLarge = errors.New("response too large")

	// ErrMissingKey, ErrNoSigningSecret, ErrNoRunTokenKey and ErrNoHTTPTransport
	// are the causes of a SetupError for a call Strait refuses to send.
	ErrMissingKey      = errors.New("no idempotency key")
	ErrNoSigningSecret = errors.New("endpoint has no signing secret")
	ErrNoRunTokenKey   = errors.New("no run token signing key")
	ErrNoHTTPTransport = errors.New("endpoint client has no transport")
)

// SetupError reports that the call could not be built, so no request was sent
// and the target did nothing wrong. It must never count against the target's
// circuit or health score. A permanent error (a sealed secret that will not
// open, a missing key) fails the run as a system error; a transient one (a
// store that did not answer) snoozes the run.
type SetupError struct {
	Err       error
	Permanent bool
}

func (e *SetupError) Error() string { return "dispatch setup: " + e.Err.Error() }

// Unwrap returns the cause.
func (e *SetupError) Unwrap() error { return e.Err }

// SpanErrorCode says that the failure is one of the server and not an expected one (telemetry.SpanCoder).
func (e *SetupError) SpanErrorCode() string { return "" }

// TargetRejectedError reports a target that answered and did not accept the
// call.
type TargetRejectedError struct {
	// Status is the HTTP status, or zero for a worker task reported as failed.
	Status int
	// Message is the failure a worker reported. It is empty for HTTP.
	Message string
	// Body is the start of an HTTP error body. It never appears in Error.
	Body string
	// RetryAfter is the delay the target asked for before the next attempt.
	RetryAfter time.Duration
	// Reason refines the status; ErrResponseTooLarge or nil.
	Reason error
	// Declared is the typed error the customer's code answered with, or nil. It decides over the
	// status.
	Declared *domain.DeclaredError
}

func (e *TargetRejectedError) Error() string {
	switch {
	case e.Declared != nil:
		return e.Declared.Error()
	case e.Reason != nil:
		return fmt.Sprintf("endpoint returned %d: %s", e.Status, e.Reason.Error())
	case e.Status != 0:
		return "endpoint returned " + strconv.Itoa(e.Status)
	default:
		return e.Message
	}
}

// Unwrap exposes the reason and, for HTTP, the equivalent domain.EndpointError.
func (e *TargetRejectedError) Unwrap() []error {
	var causes []error
	if e.Declared != nil {
		causes = append(causes, e.Declared)
	}
	if e.Reason != nil {
		causes = append(causes, e.Reason)
	}
	if e.Status != 0 {
		causes = append(causes, &domain.EndpointError{StatusCode: e.Status, Body: e.Body})
	}
	return causes
}

// SpanErrorCode names the rejection for a span (telemetry.SpanCoder).
func (e *TargetRejectedError) SpanErrorCode() string { return "target_rejected" }

// Retryable reports whether another attempt can change the answer. A declared error says so
// itself. A redirect
// is never followed and an oversize answer repeats itself, so neither is
// retried; among client errors only 408, 425 and 429 ask to be tried again.
func (e *TargetRejectedError) Retryable() bool {
	if e.Declared != nil {
		return e.Declared.Retries()
	}
	if e.Reason != nil {
		return false
	}
	switch {
	case e.Status == 0:
		return true
	case e.Status == http.StatusRequestTimeout,
		e.Status == http.StatusTooEarly,
		e.Status == http.StatusTooManyRequests:
		return true
	case e.Status >= http.StatusMultipleChoices && e.Status < http.StatusInternalServerError:
		return false
	default:
		return true
	}
}

// parseRetryAfter reads a Retry-After value in either RFC 9110 form. Anything
// unreadable or already past is zero.
func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(value, 10, 64); err == nil {
		if secs <= 0 {
			return 0
		}
		return time.Duration(min(secs, maxRetryAfterSeconds)) * time.Second
	}
	at, err := http.ParseTime(value)
	if err != nil || !at.After(now) {
		return 0
	}
	return min(at.Sub(now), maxRetryAfterSeconds*time.Second)
}

// maxRetryAfterSeconds keeps a hostile header from overflowing a duration. The
// retry policy applies its own, much smaller, cap.
const maxRetryAfterSeconds = 365 * 24 * 60 * 60

// transportError is a failure with no HTTP answer. Its text is sanitized: the
// cause carries the request URL, which often holds a token.
type transportError struct {
	kind    error
	message string
	cause   error
}

func (e *transportError) Error() string { return e.message }

// Unwrap exposes both the typed kind and the transport cause.
func (e *transportError) Unwrap() []error { return []error{e.kind, e.cause} }

// SpanErrorCode names the kind of the failure for a span (telemetry.SpanCoder).
func (e *transportError) SpanErrorCode() string {
	switch {
	case errors.Is(e.kind, ErrCallTimedOut):
		return "call_timed_out"
	case errors.Is(e.kind, ErrTargetBlocked):
		return "target_blocked"
	case errors.Is(e.kind, context.Canceled):
		return "canceled"
	default:
		return "target_unreachable"
	}
}

func newTransportError(err error) error {
	message := "http dispatch: " + httputil.SanitizeHTTPClientError(err)
	return &transportError{kind: transportKind(err, message), message: message, cause: err}
}

// NotReached reports that err of an HTTP client means nothing was there to answer: no connection, a name that does
// not resolve, or a connection that broke before the answer. A call that ran out of time after it connected and an
// address the SSRF guard refused are not.
func NotReached(err error) bool {
	if err == nil {
		return false
	}
	kind := transportKind(err, httputil.SanitizeHTTPClientError(err))
	if errors.Is(kind, ErrCallTimedOut) {
		opErr, ok := errors.AsType[*net.OpError](err)
		return ok && opErr.Op == "dial"
	}
	return errors.Is(kind, ErrTargetUnreachable)
}

// transportKind types a net/http client error. The SSRF guard reports a refused
// address with the "ssrf:" prefix; its lookup failures are not a refusal of the
// target and stay retryable.
func transportKind(err error, sanitized string) error {
	var netErr net.Error
	switch {
	case strings.Contains(sanitized, "ssrf: DNS lookup"):
		return ErrTargetUnreachable
	case strings.Contains(sanitized, "ssrf:"):
		return ErrTargetBlocked
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return ErrCallTimedOut
	case errors.Is(err, context.Canceled):
		return context.Canceled
	default:
		return ErrTargetUnreachable
	}
}
