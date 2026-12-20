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

	"github.com/google/uuid"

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
	// Payload is the input of the run. With PayloadRef it is the document object storage holds, which the trigger
	// checks against the input schema, and the run keeps only the reference.
	Payload json.RawMessage
	// PayloadRef is an input over the inline limit, stored before the trigger as a value of the run RunID (see
	// PrepareLargeTrigger). A trigger that creates no run leaves the value without an owner, and the sweep deletes it.
	PayloadRef *domain.ValueRef
	// RunID is the id of the run to create, which the value of PayloadRef was stored for. Set with PayloadRef.
	RunID          string
	IdempotencyKey string
	Priority       int
	ConcurrencyKey string
	// StartWithin is the start window: a run that has not started by then ends expired, and its
	// endpoint is never called. Zero means none.
	StartWithin time.Duration
	TriggeredBy string
	CreatedBy   string
	// Asked is who asked for the run, from events.Asked. Empty for a run nobody asked for.
	Asked json.RawMessage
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
		WorkflowID: req.WorkflowID, Slug: req.Slug, Payload: req.Payload, PayloadRef: req.PayloadRef, RunID: req.RunID,
		IdempotencyKey: req.IdempotencyKey,
		Priority:       req.Priority, ConcurrencyKey: req.ConcurrencyKey, TriggeredBy: triggeredBy, CreatedBy: req.CreatedBy,
		StartWithin: req.StartWithin, Admit: req.Admit, Asked: req.Asked,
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

// PrepareLargeTrigger refuses, before its input is uploaded, a trigger whose input is over the inline limit and that
// Trigger would refuse anyway: a bad request, a workflow the scope does not reach or that takes no run, and an input
// its current version does not accept. It returns the id of the run to store the input for, or, when the idempotency
// key of the trigger already answers with a run, that run and no id: Trigger would return it and store nothing, so
// the input is not uploaded. The trigger itself checks all of it again, in its transaction. A positive lookup bounds
// the read of the workflow only, not the checks of the input before it, which are work on a document of up to 10 MB.
func (s *Service) PrepareLargeTrigger(ctx context.Context, scope store.TenantScope, req *TriggerRequest, lookup time.Duration) (runID string, earlier *domain.WorkflowRun, err error) {
	payload, err := checkLargePayload(req.Payload)
	if err != nil {
		return "", nil, err
	}
	check := *req
	check.Payload = nil
	if err := checkTrigger(&check); err != nil {
		return "", nil, err
	}
	lookupCtx, cancel := ctx, context.CancelFunc(func() {})
	if lookup > 0 {
		lookupCtx, cancel = context.WithTimeout(ctx, lookup)
	}
	target, err := s.store.WorkflowTriggerTarget(lookupCtx, scope, req.WorkflowID, req.Slug, req.IdempotencyKey)
	cancel()
	if err != nil {
		return "", nil, triggerError(err)
	}
	// The input is checked before the key, in the order of Trigger, so a repeat answers as Trigger would.
	if err := s.schemas.Check(target.VersionID, target.InputSchema, payload); err != nil {
		return "", nil, triggerError(err)
	}
	if target.Holder != nil {
		return "", target.Holder, nil
	}
	return uuid.Must(uuid.NewV7()).String(), nil, nil
}

func checkTrigger(req *TriggerRequest) error {
	if err := checkTriggerPayload(req); err != nil {
		return err
	}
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

// checkTriggerPayload holds the input of a trigger: inline up to the inline limit, or the document of a stored value
// with its reference and the id of the run it was stored for.
func checkTriggerPayload(req *TriggerRequest) error {
	if req.PayloadRef == nil {
		if req.RunID != "" {
			return badRequest("run_id", "is set only with a stored input")
		}
		payload, err := checkPayload(req.Payload)
		if err != nil {
			return err
		}
		req.Payload = payload
		return nil
	}
	if id, err := uuid.Parse(req.RunID); err != nil || id.String() != req.RunID {
		return badRequest("run_id", "must be the id the input was stored for")
	}
	if err := req.PayloadRef.Check(); err != nil {
		return badRequest("payload_ref", err.Error())
	}
	payload, err := checkLargePayload(req.Payload)
	if err != nil {
		return err
	}
	if int64(len(payload)) != req.PayloadRef.Size {
		return badRequest("payload_ref", "has another size than the input")
	}
	req.Payload = payload
	return nil
}

// checkLargePayload returns the document of an input over the inline limit without the space around it. It is at
// most domain.MaxValueSize bytes of JSON in UTF-8: a larger input is refused with too_large, as no run can have it.
func checkLargePayload(raw json.RawMessage) (json.RawMessage, error) {
	payload := bytes.TrimSpace(raw)
	if len(payload) <= domain.InlineValueLimit {
		return nil, badRequest(fieldPayload, "an input of at most the inline limit is sent inline")
	}
	if err := domain.CheckValueSize(int64(len(payload))); err != nil {
		return nil, PayloadTooLarge(err)
	}
	if !utf8.Valid(payload) || !json.Valid(payload) {
		return nil, badRequest(fieldPayload, "must be JSON")
	}
	return payload, nil
}

// fieldPayload is the field of a trigger that holds its input.
const fieldPayload = "payload"

// PayloadTooLarge is the refusal of an input no run can have: over domain.MaxValueSize, or over the inline limit on a
// server without object storage.
func PayloadTooLarge(err error) *Error {
	return &Error{Code: CodeTooLarge, Status: http.StatusRequestEntityTooLarge, Field: fieldPayload, Message: err.Error()}
}

// checkPayload returns the payload without the space around it, or nil for none.
func checkPayload(raw json.RawMessage) (json.RawMessage, error) {
	payload := bytes.TrimSpace(raw)
	if len(payload) == 0 {
		return nil, nil
	}
	if len(payload) > domain.InlineValueLimit {
		return nil, &Error{
			Code: CodeTooLarge, Status: http.StatusRequestEntityTooLarge, Field: fieldPayload,
			Message: fmt.Sprintf("the payload is over %d bytes", domain.InlineValueLimit),
		}
	}
	if !json.Valid(payload) || !utf8.Valid(payload) {
		return nil, badRequest(fieldPayload, "must be JSON")
	}
	return payload, nil
}

func triggerError(err error) error {
	switch {
	case errors.Is(err, store.ErrWorkflowNotFound), errors.Is(err, store.ErrRunNotFound):
		return &Error{Code: CodeNotFound, Status: http.StatusNotFound, Message: "workflow not found"}
	case errors.Is(err, store.ErrWorkflowDisabled):
		return &Error{Code: CodeConflict, Status: http.StatusConflict, Message: "workflow is disabled"}
	case errors.Is(err, domain.ErrEnvironmentArchived):
		return &Error{Code: CodeConflict, Status: http.StatusConflict, Message: "environment is archived"}
	case errors.Is(err, domain.ErrWorkflowInputInvalid):
		return &Error{Code: CodeBadRequest, Status: http.StatusBadRequest, Field: fieldPayload, Message: err.Error()}
	}
	return fmt.Errorf("trigger workflow: %w", err)
}
