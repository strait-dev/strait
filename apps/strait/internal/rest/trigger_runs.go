package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

var _ deadletter.Store = (*store.Queries)(nil)

// runTriggerer creates the runs this server triggers.
func (s *Server) runTriggerer() *runs.Triggerer {
	return runs.NewTriggerer(s.store, s.queue, s.triggerDeadLetterOptions()...)
}

// triggerDeadLetterOptions applies the dead-letter cap to new triggers.
func (s *Server) triggerDeadLetterOptions() []runs.Option {
	if s.config == nil {
		return nil
	}
	counts, ok := s.store.(deadletter.Counter)
	if !ok {
		return nil
	}
	return []runs.Option{runs.WithDeadLetterLimit(runs.DeadLetterLimit{
		Store:  counts,
		Limits: s.config.DeadLetterLimits(),
	})}
}

// triggerRunsAPIError maps a refusal of the runs module to its response. It
// returns nil for any other error.
func triggerRunsAPIError(err error) error {
	var invalid *runs.InvalidTriggerError
	switch {
	case errors.As(err, &invalid) && invalid.Reason == runs.ReasonJobDisabled:
		return triggerRefusal(http.StatusBadRequest, ErrorCodeBadRequest, "job is disabled", invalid.Reason)
	case errors.As(err, &invalid) && invalid.Reason == runs.ReasonJobPaused:
		return triggerRefusal(http.StatusConflict, ErrorCodeConflict,
			"job is paused -- resume it before triggering new runs", invalid.Reason)
	case errors.As(err, &invalid) && invalid.Reason == runs.ReasonPayloadTooLarge:
		return triggerRefusal(http.StatusRequestEntityTooLarge, ErrorCodePayloadTooLarge,
			fmt.Sprintf("the payload is over the limit of %d bytes", domain.MaxValueSize), invalid.Reason)
	case errors.Is(err, runs.ErrDeadLetterFull):
		return triggerRefusal(http.StatusConflict, ErrorCodeConflict,
			"dead letter queue is full -- replay or purge dead-lettered runs before triggering new ones", "dead_letter_full")
	case errors.Is(err, runs.ErrJobNotFound):
		return huma.Error404NotFound("job not found")
	default:
		return nil
	}
}

func triggerRefusal(status int, code, message string, reason runs.InvalidReason) error {
	return &typedAPIError{
		status: status,
		apiError: APIError{
			Code:    code,
			Message: message,
			Details: []string{"reason=" + string(reason)},
		},
	}
}

// checkTriggerDeadLetterLimit is for triggers that are accepted now and create
// their run later.
func (s *Server) checkTriggerDeadLetterLimit(ctx context.Context, projectID, jobID string) error {
	err := s.runTriggerer().CheckDeadLetterLimit(ctx, projectID, jobID)
	if err == nil {
		return nil
	}
	if apiErr := triggerRunsAPIError(err); apiErr != nil {
		return apiErr
	}
	return internalError("failed to check the dead letter limit", err)
}

// inSavepoint runs fn so that what it wrote is undone when it fails. The
// request transaction also rolls back on a 4xx, but a request that goes on after
// a failure (a trigger midway, the next item of a bulk request) keeps working on
// that transaction, so work that must not survive the failure goes on a
// savepoint under it, or on a transaction of its own when the request has none.
// A caller that already holds one passes it as tx.
func (s *Server) inSavepoint(ctx context.Context, tx store.DBTX, fn func(context.Context, store.DBTX) error) error {
	if tx != nil {
		return fn(ctx, tx)
	}
	if requestTx, ok := store.TxFromContext(ctx); ok {
		return store.WithSavepoint(ctx, requestTx, fn)
	}
	if txer, ok := s.store.(triggerLimitTransactioner); ok {
		return txer.WithTx(ctx, fn)
	}
	return fn(ctx, nil)
}
