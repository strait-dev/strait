package rest

import (
	"errors"
	"math"
	"net/http"
	"strconv"
	"time"

	"strait/internal/usage"
)

// usageAPIError maps an error from the Usage module to the error the caller sees, or nil
// when err is not a usage error. A limit refusal is 429 with code limit_exceeded and the
// limit, the amount used, and the reset time (REST-088). A full event source is 409 with
// the same body: no wait lifts it, only removing a subscription does. A usage store that
// cannot answer is 503 with code service_degraded (REST-089); the cause is logged and not
// sent to the client. A check that deadlocked or timed out on its lock is answered like
// any other write that lost to a concurrent one.
func usageAPIError(err error) error {
	if over, ok := errors.AsType[*usage.OverLimitError](err); ok {
		limit, current := over.Limit, over.Used
		body := APIError{
			Code:    ErrorCodeLimitExceeded,
			Message: usageLimitMessage(over.Kind),
			Kind:    over.Kind,
			Limit:   &limit,
			Current: &current,
		}
		headers := map[string]string{}
		if !over.ResetAt.IsZero() {
			resetAt := over.ResetAt.UTC()
			body.ResetAt = &resetAt
			if wait := time.Until(resetAt); wait > 0 {
				headers[headerRetryAfter] = strconv.Itoa(int(math.Ceil(wait.Seconds())))
			}
		}
		status := http.StatusTooManyRequests
		if over.Kind == string(usage.LimitSubscriptionsPerSource) {
			status = http.StatusConflict
		}
		return &typedAPIError{status: status, apiError: body, headers: headers}
	}
	if errors.Is(err, usage.ErrServiceDegraded) {
		// A check that lost to a concurrent write says nothing of the usage store.
		if isConcurrentWrite(err) {
			return internalError("usage check lost to a concurrent write", err)
		}
		return &typedAPIError{
			cause:    err,
			status:   http.StatusServiceUnavailable,
			apiError: APIError{Code: ErrorCodeServiceDegraded, Message: "usage service degraded, retry shortly"},
			headers:  map[string]string{headerRetryAfter: "5"},
		}
	}
	return nil
}

// usageLimitMessage is the message of a refusal by the limit kind, with the reason where a caller would not guess it.
func usageLimitMessage(kind string) string {
	if kind == string(usage.LimitStoredEvents) {
		return "project limit reached: stored_events: the project keeps as many stored events as its limit allows. " +
			"New events are refused until older ones are deleted, which happens once they are past the event retention " +
			"and no open run may still take them"
	}
	return "project limit reached: " + kind
}
