package workflows

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"
	"unicode/utf8"

	"strait/internal/domain"
	"strait/internal/store"
)

// Bounds of a trigger.
const (
	// MaxIdempotencyKeyLength is the longest idempotency key of a trigger.
	MaxIdempotencyKeyLength = 255
	// MaxConcurrencyKeyLength is the longest concurrency key, as for a job.
	MaxConcurrencyKeyLength = 256
	// MaxPriority is the highest priority, as for a job.
	MaxPriority = 10
	// MaxStartWindow is the longest start window.
	MaxStartWindow = 30 * 24 * time.Hour
)

// TriggerRequest is a run of a workflow to create.
type TriggerRequest struct {
	// WorkflowID or Slug names the workflow. See store.WorkflowTrigger.
	WorkflowID, Slug string
	Payload          json.RawMessage
	IdempotencyKey   string
	Priority         int
	ConcurrencyKey   string
	// StartWithin is the start window: a run that has not started by then ends expired, and its
	// endpoint is never called. Zero means none.
	StartWithin time.Duration
	TriggeredBy string
	CreatedBy   string
	// Admit, when set, holds the limits of the project in the transaction that creates the run, as for a job
	// run. See store.WorkflowTrigger.
	Admit func(ctx context.Context, tx store.DBTX, projectID string) error
}

// Trigger creates a run of the workflow, pinned to its current code version. A repeated
// idempotency key returns the run of the first trigger, with fresh false.
//
// A disabled or archived workflow answers 409 and a workflow the scope does not reach 404; neither
// writes anything.
func (s *Service) Trigger(ctx context.Context, scope store.TenantScope, req *TriggerRequest) (run *domain.WorkflowRun, fresh bool, err error) {
	if err := checkTrigger(req); err != nil {
		return nil, false, err
	}
	triggeredBy := req.TriggeredBy
	if triggeredBy == "" {
		triggeredBy = domain.TriggerManual
	}
	trigger := &store.WorkflowTrigger{
		WorkflowID: req.WorkflowID, Slug: req.Slug, Payload: req.Payload, IdempotencyKey: req.IdempotencyKey,
		Priority: req.Priority, ConcurrencyKey: req.ConcurrencyKey, TriggeredBy: triggeredBy, CreatedBy: req.CreatedBy,
		StartWithin: req.StartWithin, Admit: req.Admit,
		CheckInput: func(versionID string, schema json.RawMessage) error {
			return s.schemas.Check(versionID, schema, req.Payload)
		},
	}
	run, fresh, err = s.store.TriggerWorkflow(ctx, scope, trigger, s.runCreated)
	if err != nil {
		return nil, false, triggerError(err)
	}
	return run, fresh, nil
}

func checkTrigger(req *TriggerRequest) error {
	payload, err := checkPayload(req.Payload)
	if err != nil {
		return err
	}
	req.Payload = payload
	if len(req.IdempotencyKey) > MaxIdempotencyKeyLength || !utf8.ValidString(req.IdempotencyKey) {
		return badRequest("idempotency_key", "must be at most 255 bytes of UTF-8")
	}
	if len(req.ConcurrencyKey) > MaxConcurrencyKeyLength || !utf8.ValidString(req.ConcurrencyKey) {
		return badRequest("concurrency_key", "must be at most 256 bytes of UTF-8")
	}
	if req.Priority < 0 || req.Priority > MaxPriority {
		return badRequest("priority", "must be 0 to 10")
	}
	if req.StartWithin < 0 || req.StartWithin > MaxStartWindow {
		return badRequest("ttl_secs", "must be 0 to 2592000")
	}
	return nil
}

// checkPayload returns the payload without the space around it, or nil for none.
func checkPayload(raw json.RawMessage) (json.RawMessage, error) {
	payload := bytes.TrimSpace(raw)
	if len(payload) == 0 {
		return nil, nil
	}
	if len(payload) > domain.InlineValueLimit {
		return nil, &Error{
			Code: CodeTooLarge, Status: http.StatusRequestEntityTooLarge, Field: "payload",
			Message: fmt.Sprintf("the payload is over %d bytes", domain.InlineValueLimit),
		}
	}
	if !json.Valid(payload) || !utf8.Valid(payload) {
		return nil, badRequest("payload", "must be JSON")
	}
	return payload, nil
}

func triggerError(err error) error {
	switch {
	case errors.Is(err, store.ErrWorkflowNotFound), errors.Is(err, store.ErrRunNotFound):
		return &Error{Code: CodeNotFound, Status: http.StatusNotFound, Message: "workflow not found"}
	case errors.Is(err, store.ErrWorkflowDisabled):
		return &Error{Code: CodeConflict, Status: http.StatusConflict, Message: "workflow is disabled"}
	case errors.Is(err, domain.ErrWorkflowInputInvalid):
		return &Error{Code: CodeBadRequest, Status: http.StatusBadRequest, Field: "payload", Message: err.Error()}
	}
	return fmt.Errorf("trigger workflow: %w", err)
}
