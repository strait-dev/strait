package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"strait/internal/domain"

	"github.com/danielgtaylor/huma/v2"
)

func (s *Server) loadBulkTriggerJob(ctx context.Context, jobID string) (*domain.Job, error) {
	job, err := s.loadRunCreationJob(ctx, jobID, "bulk_trigger_job.project_match", "handleBulkTriggerJob")
	if err != nil {
		return nil, err
	}
	if err := ensureJobTriggerable(job); err != nil {
		return nil, err
	}
	if err := s.requireRunTargetAllowed(ctx, job.ProjectID, job); err != nil {
		return nil, err
	}
	return job, nil
}

func (s *Server) validateBulkTriggerRequest(req BulkTriggerRequest) error {
	if err := s.validate.Struct(&req); err != nil {
		return newValidationError(err)
	}
	if len(req.Items) > s.config.MaxBulkTriggerItems {
		return huma.Error400BadRequest(fmt.Sprintf("maximum %d items per bulk trigger request", s.config.MaxBulkTriggerItems))
	}
	return nil
}

func (s *Server) validateBulkTriggerItem(job *domain.Job, item BulkTriggerItem, itemIdx int) error {
	req := item.triggerRequest()
	// The trace headers are checked once for the whole request, not per item.
	if err := s.validateTriggerJobInput(&TriggerJobInput{}, &req); err != nil {
		return bulkItemError(itemIdx, err)
	}
	field := fmt.Sprintf("timeout_secs for item %d", itemIdx)
	if err := checkAttemptTimeout(field, job, item.TimeoutSecs, item.RunTimeoutSecs); err != nil {
		return err
	}
	if err := validatePayloadAgainstSchema(item.Payload, job.PayloadSchema); err != nil {
		return huma.Error400BadRequest(fmt.Sprintf("payload validation failed for item %d: %v", itemIdx, err))
	}
	return nil
}

// bulkItemError names the item a single-trigger refusal is about, so a caller
// submitting a large batch can find it. A server failure is returned as it is.
func bulkItemError(itemIdx int, err error) error {
	if typed, ok := errors.AsType[*typedAPIError](err); ok {
		named := *typed
		named.apiError.Message = fmt.Sprintf("item %d: %s", itemIdx, typed.apiError.Message)
		return &named
	}
	var statusErr huma.StatusError
	if errors.As(err, &statusErr) && statusErr.GetStatus() < http.StatusInternalServerError {
		return huma.NewError(statusErr.GetStatus(), fmt.Sprintf("item %d: %s", itemIdx, statusErr.Error()))
	}
	return err
}

func bulkHasIdempotencyKey(items []BulkTriggerItem) bool {
	for _, item := range items {
		if item.IdempotencyKey != "" {
			return true
		}
	}
	return false
}
