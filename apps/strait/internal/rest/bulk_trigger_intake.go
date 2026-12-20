package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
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
	if len(req.Items) > s.config.MaxBulkTriggerItems {
		return huma.Error400BadRequest(fmt.Sprintf("maximum %d items per bulk trigger request", s.config.MaxBulkTriggerItems))
	}
	return nil
}

// bulkItem is one item that passed the checks that read nothing from the
// database, with its payload in canonical form.
type bulkItem struct {
	req            TriggerRequest
	payload        json.RawMessage
	idempotencyKey string
}

// readBulkTriggerItems checks the items in order and returns the ones before the
// first that is refused, with its refusal. An earlier item can still be refused
// by a limit, and that refusal then answers the request.
func (s *Server) readBulkTriggerItems(job *domain.Job, items []BulkTriggerItem) ([]bulkItem, error) {
	read := make([]bulkItem, 0, len(items))
	for i := range items {
		item, err := s.readBulkTriggerItem(job, &items[i], i)
		if err != nil {
			return read, err
		}
		read = append(read, item)
	}
	return read, nil
}

func (s *Server) readBulkTriggerItem(job *domain.Job, item *BulkTriggerItem, itemIdx int) (bulkItem, error) {
	req := item.triggerRequest()
	// The trace headers are checked once for the whole request, not per item.
	if err := s.validateTriggerJobInput(&TriggerJobInput{}, &req); err != nil {
		return bulkItem{}, bulkItemError(itemIdx, err)
	}
	if item.TimeoutSecs != 0 {
		field := fmt.Sprintf("timeout_secs for item %d", itemIdx)
		if err := checkAttemptTimeout(field, job, item.TimeoutSecs, item.RunTimeoutSecs); err != nil {
			return bulkItem{}, err
		}
	}
	if err := validatePayloadAgainstSchema(item.Payload, job.PayloadSchema); err != nil {
		return bulkItem{}, huma.Error400BadRequest(fmt.Sprintf("payload validation failed for item %d: %v", itemIdx, err))
	}
	payload, _, err := canonicalizePayload(item.Payload)
	if err != nil {
		return bulkItem{}, huma.Error400BadRequest(fmt.Sprintf("invalid payload for item %d: %v", itemIdx, err))
	}
	if item.IdempotencyKey != "" {
		if err := validateTriggerCallerKey(item.IdempotencyKey); err != nil {
			return bulkItem{}, huma.Error400BadRequest(fmt.Sprintf("invalid idempotency key for item %d: %v", itemIdx, err))
		}
	}
	return bulkItem{req: req, payload: payload, idempotencyKey: item.IdempotencyKey}, nil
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
