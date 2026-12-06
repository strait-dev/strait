package api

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
// limit, the amount used, and the reset time (REST-088). A usage store that cannot answer
// is 503 with code service_degraded (REST-089); the cause is not sent to the client.
func usageAPIError(err error) error {
	var over *usage.OverLimitError
	if errors.As(err, &over) {
		limit, current := over.Limit, over.Used
		body := APIError{
			Code:    ErrorCodeLimitExceeded,
			Message: "project limit reached: " + over.Kind,
			Kind:    over.Kind,
			Limit:   &limit,
			Current: &current,
		}
		headers := map[string]string{}
		if !over.ResetAt.IsZero() {
			resetAt := over.ResetAt.UTC()
			body.ResetAt = &resetAt
			if wait := time.Until(resetAt); wait > 0 {
				headers["Retry-After"] = strconv.Itoa(int(math.Ceil(wait.Seconds())))
			}
		}
		return &typedAPIError{status: http.StatusTooManyRequests, apiError: body, headers: headers}
	}
	if errors.Is(err, usage.ErrServiceDegraded) {
		return &typedAPIError{
			status:   http.StatusServiceUnavailable,
			apiError: APIError{Code: ErrorCodeServiceDegraded, Message: "usage service degraded, retry shortly"},
			headers:  map[string]string{"Retry-After": "5"},
		}
	}
	return nil
}
