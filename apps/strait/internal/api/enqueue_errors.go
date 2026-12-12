package api

import (
	"errors"
	"math"
	"net/http"
	"strconv"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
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
	if _, ok := errors.AsType[*queue.UnpreparedRoutesError](err); ok {
		// The route is set up as soon as a connection is free; the request is
		// refused rather than left holding one while it waits.
		return &typedAPIError{
			status: http.StatusServiceUnavailable,
			apiError: APIError{
				Code:    ErrorCodeServiceUnavailable,
				Message: "queue route is being set up",
				Details: []string{"retry_after_seconds=1"},
			},
			headers: map[string]string{headerRetryAfter: "1"},
		}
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
			headerRetryAfter: strconv.Itoa(retryAfterSeconds),
		},
	}
}
