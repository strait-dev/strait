package api

import (
	"errors"
	"math"
	"net/http"
	"strconv"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
)

func enqueueAPIError(err error) error {
	if errors.Is(err, store.ErrJobVersionNotFound) {
		return huma.Error404NotFound("job version not found")
	}
	if errors.Is(err, domain.ErrParentDeadlinePassed) {
		return huma.Error400BadRequest(domain.ErrParentDeadlinePassed.Error())
	}
	if usageErr := usageAPIError(err); usageErr != nil {
		return usageErr
	}
	throttled, ok := queue.AsThrottled(err)
	if !ok {
		return nil
	}

	retryAfterSeconds := 1
	if throttled.RetryAfter > 0 {
		retryAfterSeconds = max(int(math.Ceil(throttled.RetryAfter.Seconds())), 1)
	}

	return &typedAPIError{
		status: http.StatusTooManyRequests,
		apiError: APIError{
			Code:    ErrorCodeEnqueueThrottled,
			Message: "enqueue throttled",
			Details: []string{"retry_after_seconds=" + strconv.Itoa(retryAfterSeconds)},
		},
		headers: map[string]string{
			"Retry-After": strconv.Itoa(retryAfterSeconds),
		},
	}
}
