package workflows

import (
	"context"
	"fmt"
	"strings"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// Pause, resume and cancel of workflow runs (specs/workflowcall, specs/deadline), and the typed error a parent gets
// from a child that failed.

// DefaultCancelReason is the error a canceled run keeps when the request gives none.
const DefaultCancelReason = "canceled by user"

// ErrTypeChildFailed is the error of an invoke whose child ended without a result and without a typed error.
const ErrTypeChildFailed = "strait.child_failed"

// ControlStore pauses, resumes and cancels workflow runs.
type ControlStore interface {
	PauseWorkflowRun(ctx context.Context, scope store.TenantScope, runID string) (store.WorkflowRunControl, error)
	ResumeWorkflowRun(ctx context.Context, scope store.TenantScope, runID string, announce store.WorkflowQueuedAnnouncer) (store.WorkflowRunControl, error)
	CancelWorkflowRun(ctx context.Context, scope store.TenantScope, runID, reason string, now time.Time) (store.WorkflowRunControl, error)
}

var _ ControlStore = (*store.Queries)(nil)

// Controls pauses, resumes and cancels the workflow runs of a project.
type Controls struct {
	db       ControlStore
	announce store.WorkflowQueuedAnnouncer
	now      func() time.Time
}

// NewControls returns the controls over db. announce sends the ready event of a run a resume queues, in the
// transaction of the resume; nil leaves it to the reconciler of the queue.
func NewControls(db ControlStore, announce store.WorkflowQueuedAnnouncer) *Controls {
	return &Controls{db: db, announce: announce, now: time.Now}
}

// Pause pauses a run. A running run is paused when its call ends, after the step in flight is saved (P5-D8).
func (c *Controls) Pause(ctx context.Context, scope store.TenantScope, runID string) (store.WorkflowRunControl, error) {
	out, err := c.db.PauseWorkflowRun(ctx, scope, runID)
	if err != nil {
		return out, fmt.Errorf("pause workflow run: %w", err)
	}
	return out, nil
}

// Resume resumes a paused run, or takes back the pause request of a running one.
func (c *Controls) Resume(ctx context.Context, scope store.TenantScope, runID string) (store.WorkflowRunControl, error) {
	out, err := c.db.ResumeWorkflowRun(ctx, scope, runID, c.announce)
	if err != nil {
		return out, fmt.Errorf("resume workflow run: %w", err)
	}
	return out, nil
}

// Cancel ends a run at once as canceled, and every run below it. reason is kept as the run's error.
func (c *Controls) Cancel(ctx context.Context, scope store.TenantScope, runID, reason string) (store.WorkflowRunControl, error) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = DefaultCancelReason
	}
	out, err := c.db.CancelWorkflowRun(ctx, scope, runID, reason, c.now())
	if err != nil {
		return out, fmt.Errorf("cancel workflow run: %w", err)
	}
	return out, nil
}

// ChildStepError is the error the invoke step of a parent saves when its child ended without a result. A child that
// failed with a typed error gives it to the parent with its type, message and data, so the parent's code catches it
// by type; it is not tried again, because the child has used its own tries. Any other end is strait.child_failed,
// and its message says how the child ended. The reason is job_error in both: a client refuses a call whose journal
// holds a reason that is not in the protocol, and the status of a run is not one.
func ChildStepError(state domain.RunStateName, declared *domain.DeclaredError, message string) *StepError {
	noRetry := false
	if declared != nil && declared.Type != "" && !strings.HasPrefix(declared.Type, "strait.") {
		return &StepError{
			Type: declared.Type, Message: declared.Message, Data: declared.Data, Retry: &noRetry,
			Reason: string(domain.FailureReasonJobError),
		}
	}
	if message == "" {
		message = "the child run ended " + string(state)
	}
	return &StepError{Type: ErrTypeChildFailed, Message: message, Retry: &noRetry, Reason: string(domain.FailureReasonJobError)}
}
