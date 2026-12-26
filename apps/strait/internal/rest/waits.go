package rest

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

const (
	messageWaitEnded = "the wait has ended"
	canceledByUser   = "canceled by user"
)

// waitStore is how the API reads the waits of runs of every kind.
type waitStore interface {
	GetRunWait(ctx context.Context, scope store.TenantScope, waitID string) (*domain.EventTrigger, error)
	ListRunWaits(ctx context.Context, scope store.TenantScope, filter store.RunWaitFilter) ([]domain.EventTrigger, error)
}

var _ waitStore = (*store.Queries)(nil)

// waitsAPI is the waits of runs for an event.
type waitsAPI struct{ s *Server }

type GetEventTriggerInput struct {
	WaitID string `path:"wait_id"`
}
type GetEventTriggerOutput struct {
	Body *domain.EventTrigger
}

func (a waitsAPI) get(ctx context.Context, input *GetEventTriggerInput) (*GetEventTriggerOutput, error) {
	trigger, err := a.s.ownedEventTrigger(ctx, input.WaitID)
	if err != nil {
		return nil, err
	}
	return &GetEventTriggerOutput{Body: redactedEventTrigger(trigger)}, nil
}

type CancelEventTriggerInput struct {
	WaitID string `path:"wait_id"`
}
type CancelEventTriggerOutput struct {
	Body *domain.EventTrigger
}

func (a waitsAPI) cancel(ctx context.Context, input *CancelEventTriggerInput) (*CancelEventTriggerOutput, error) {
	trigger, err := a.s.ownedEventTrigger(ctx, input.WaitID)
	if err != nil {
		return nil, err
	}
	if trigger.Status != domain.EventTriggerStatusWaiting {
		return nil, huma.Error409Conflict(messageWaitEnded)
	}
	if trigger.SourceType == domain.EventSourceWorkflowRun {
		return a.cancelWorkflowRun(ctx, trigger)
	}
	triggerScope, err := requestScopeIn(ctx, trigger.ProjectID)
	if err != nil {
		return nil, err
	}
	projectScope, err := requestProjectScope(trigger.ProjectID)
	if err != nil {
		return nil, err
	}
	// The run comes before its wait, as it does for an event and a timeout, so the first of them wins
	// and none waits for another in a circle.
	if err := a.s.eventTriggerStore().LockRunOfEventWait(ctx, trigger.ID); err != nil {
		return nil, internalError("failed to cancel the wait", err)
	}
	if err := a.s.eventTriggerStore().UpdateEventTriggerStatusFromScoped(ctx, triggerScope, trigger.ID, domain.EventTriggerStatusWaiting, domain.EventTriggerStatusCanceled, nil, nil, canceledByUser); err != nil {
		if errors.Is(err, store.ErrEventTriggerConflict) {
			return nil, huma.Error409Conflict(messageWaitEnded)
		}
		return nil, internalError("failed to cancel the wait", err)
	}
	trigger.Status = domain.EventTriggerStatusCanceled
	trigger.Error = canceledByUser
	a.publishCanceled(ctx, trigger)
	if err := a.endWaiter(ctx, projectScope, trigger); err != nil {
		return nil, internalError("failed to cancel the wait", err)
	}
	if a.s.metrics != nil {
		attrs := metric.WithAttributes(attribute.String(fieldSourceType, trigger.SourceType))
		a.s.metrics.EventTriggersTimedOut.Add(ctx, 1, attrs)
	}
	a.auditCanceled(ctx, trigger)
	return &CancelEventTriggerOutput{Body: redactedEventTrigger(trigger)}, nil
}

// endWaiter fails the step or cancels the job run that waits. An error takes the cancel of the wait back with it, or the
// run would wait for nothing.
func (a waitsAPI) endWaiter(ctx context.Context, scope store.ProjectScope, wait *domain.EventTrigger) error {
	switch {
	case wait.SourceType == domain.EventSourcePipelineStep && wait.PipelineStepRunID != "":
		failed := map[string]any{fieldFinishedAt: time.Now(), fieldError: "event trigger canceled by user"}
		if err := a.s.pipelineRunStore().UpdateStepRunStatusScoped(ctx, scope, wait.PipelineStepRunID, domain.StepFailed, failed); err != nil {
			return fmt.Errorf("fail the step that waits: %w", err)
		}
		if wait.PipelineRunID != "" && a.s.pipelineCallback != nil {
			a.s.pipelineCallback.OnStepFailed(ctx, wait.PipelineRunID, wait.PipelineStepRunID)
		}
	case wait.SourceType == domain.EventSourceJobRun && wait.JobRunID != "":
		if err := a.s.runStore().UpdateRunStatusScoped(ctx, scope, wait.JobRunID, domain.RunStateWaiting, domain.RunStateCanceled, nil); err != nil {
			return fmt.Errorf("cancel the run that waits: %w", err)
		}
	}
	return nil
}

// cancelWorkflowRun ends the workflow run that waits, as the cancel of that run does, which closes all its waits.
func (a waitsAPI) cancelWorkflowRun(ctx context.Context, wait *domain.EventTrigger) (*CancelEventTriggerOutput, error) {
	if _, err := a.s.controlRun(ctx, wait.WorkflowRunID, runs.OperationCancel, canceledByUser); err != nil {
		return nil, err
	}
	canceled, err := a.s.ownedEventTrigger(ctx, wait.ID)
	if err != nil {
		return nil, err
	}
	if canceled.Status != domain.EventTriggerStatusCanceled {
		// It ended while the run was waited for. The refusal takes the cancel of the run back.
		return nil, huma.Error409Conflict(messageWaitEnded)
	}
	a.publishCanceled(ctx, canceled)
	a.auditCanceled(ctx, canceled)
	return &CancelEventTriggerOutput{Body: redactedEventTrigger(canceled)}, nil
}

// publishCanceled tells the streams of a wait that it was canceled, once that has committed: a cancel that rolls
// back leaves the wait open.
func (a waitsAPI) publishCanceled(ctx context.Context, wait *domain.EventTrigger) {
	canceled := *wait
	publish := func(ctx context.Context) { a.s.publishTriggerStatusChange(ctx, &canceled) }
	if !registerTxCompletionHooks(ctx, publish, nil) {
		publish(ctx)
	}
}

func (a waitsAPI) auditCanceled(ctx context.Context, wait *domain.EventTrigger) {
	a.s.emitAuditEvent(ctx, domain.AuditActionEventTriggerCancelled, resourceWait, wait.ID, map[string]any{
		fieldEventKey: wait.EventKey, fieldSourceType: wait.SourceType,
	})
}

type ListEventTriggersInput struct {
	Status     string `query:"status"`
	Key        string `query:"key" doc:"Only the waits on one event key"`
	RunID      string `query:"run_id" doc:"Only the waits of one run"`
	SourceType string `query:"source_type"`
	Limit      string `query:"limit"`
	Cursor     string `query:"cursor"`
}
type ListEventTriggersOutput struct {
	Body Page[domain.EventTrigger]
}

func (a waitsAPI) list(ctx context.Context, input *ListEventTriggersInput) (*ListEventTriggersOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	waits, scope, err := areaRead[waitStore](ctx, a.s)
	if err != nil {
		return nil, err
	}
	if input.Key != "" {
		if msg := validateEventKey(input.Key); msg != "" {
			return nil, huma.Error400BadRequest(msg)
		}
	}
	found, err := waits.ListRunWaits(ctx, scope, store.RunWaitFilter{ //nolint:nilaway // areaRead gives a store whenever it gives no error.
		Status: input.Status, EventKey: input.Key, RunID: input.RunID, SourceType: input.SourceType, Limit: limit + 1, Cursor: cursor,
	})
	if err != nil {
		return nil, internalError("failed to list waits", err)
	}
	return &ListEventTriggersOutput{Body: paginatedResult(redactedEventTriggers(found), limit, func(t domain.EventTrigger) string {
		return rowCursor(t.RequestedAt, t.ID)
	})}, nil
}
