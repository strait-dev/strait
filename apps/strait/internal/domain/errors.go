package domain

import (
	"errors"
	"fmt"
)

// Sentinel errors for common domain conditions.
var (
	ErrJobDisabled = errors.New("job is disabled")

	// ErrReopenRefused is wrapped by the error the retry and replay routes get when the workflow
	// run or a step is in a state they do not reopen. Its message says which.
	ErrReopenRefused = errors.New("reopen refused")

	// ErrIdempotencyConflict is returned when an insert fails due to the
	// idempotency unique index constraint (idx_runs_idempotency). Callers
	// should retry by looking up the existing run via GetRunByIdempotencyKey.
	ErrIdempotencyConflict = errors.New("idempotency key conflict")

	// ErrParentDeadlinePassed is returned when a run tries to spawn a child after its own run
	// timeout has passed.
	ErrParentDeadlinePassed = errors.New("invalid trigger: the parent run is past its run timeout deadline")

	// ErrCronFireAlreadyRun is returned when a workflow run for a schedule's fire
	// time already exists (idx_workflow_runs_cron_fire_key).
	ErrCronFireAlreadyRun = errors.New("schedule fire already has a workflow run")

	// ErrChainAlreadyStarted is returned when a workflow run for the end of a job run already
	// exists (idx_workflow_runs_chain_source), so a second start of the same chain has nothing
	// to create.
	ErrChainAlreadyStarted = errors.New("chain already has a workflow run")

	// ErrWorkflowRunNotPaused is returned when a workflow run that is not paused is resumed.
	ErrWorkflowRunNotPaused = errors.New("workflow run is not paused")

	// ErrWorkflowPolicyViolation is wrapped by the error naming the rule of the project's
	// workflow policy that a definition breaks.
	ErrWorkflowPolicyViolation = errors.New("workflow policy violation")

	// ErrWorkflowDisabled is returned when a disabled workflow is started or retried.
	ErrWorkflowDisabled = errors.New("workflow is disabled")

	// ErrWorkflowRunLimit is returned when a workflow already has as many running
	// runs as max_concurrent_runs, or skip_if_running for a scheduled run, allows.
	ErrWorkflowRunLimit = errors.New("workflow run limit")

	// ErrCanaryNotFound is returned when no active canary deployment exists.
	ErrCanaryNotFound = errors.New("no active canary deployment found")
	// ErrChainRefused marks a chained start that was refused for a reason a later
	// attempt would meet again.
	ErrChainRefused = errors.New("chain refused")
)

// WorkflowRunLimitReached is the refusal of a run that would exceed limit. It
// matches ErrWorkflowRunLimit.
func WorkflowRunLimitReached(workflowID string, limit int) error {
	return fmt.Errorf("workflow %s: max concurrent runs (%d) reached: %w", workflowID, limit, ErrWorkflowRunLimit)
}

// EndpointError is returned when a job endpoint responds with a non-2xx status.
type EndpointError struct {
	StatusCode int
	Body       string
}

func (e *EndpointError) Error() string {
	return fmt.Sprintf("endpoint returned %d", e.StatusCode)
}

// FieldError is returned when an unsupported field is used in an update operation.
type FieldError struct {
	Field string
}

func (e *FieldError) Error() string {
	return fmt.Sprintf("unsupported update field: %s", e.Field)
}

// ConfigError is returned when configuration validation fails.
type ConfigError struct {
	Field   string
	Message string
}

func (e *ConfigError) Error() string {
	return fmt.Sprintf("config %s: %s", e.Field, e.Message)
}
