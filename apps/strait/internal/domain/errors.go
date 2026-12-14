package domain

import (
	"errors"
	"fmt"
)

// Sentinel errors for common domain conditions.
var (
	ErrJobDisabled = errors.New("job is disabled")

	// ErrRetryRefused is wrapped by the error of a retry or replay that the state of the pipeline run or
	// of the step does not allow. Its message says why.
	ErrRetryRefused = errors.New("retry refused")

	// ErrUndoRefused is wrapped by the error of a request to undo a pipeline run that cannot be undone.
	// Its message says why.
	ErrUndoRefused = errors.New("undo refused")

	// ErrIdempotencyConflict is returned when an insert fails due to the
	// idempotency unique index constraint (idx_runs_idempotency). Callers
	// should retry by looking up the existing run via GetRunByIdempotencyKey.
	ErrIdempotencyConflict = errors.New("idempotency key conflict")

	// ErrParentDeadlinePassed is returned when a run tries to spawn a child after its own run
	// timeout has passed.
	ErrParentDeadlinePassed = errors.New("invalid trigger: the parent run is past its run timeout deadline")

	// ErrCronFireAlreadyRun is returned when a pipeline run for a schedule's fire
	// time already exists (idx_pipeline_runs_cron_fire_key).
	ErrCronFireAlreadyRun = errors.New("schedule fire already has a pipeline run")

	// ErrChainAlreadyStarted is returned when a pipeline run for the end of a job run already
	// exists (idx_pipeline_runs_chain_source), so a second start of the same chain has nothing
	// to create.
	ErrChainAlreadyStarted = errors.New("chain already has a pipeline run")

	// ErrPipelineRunNotPaused is returned when a pipeline run that is not paused is resumed.
	ErrPipelineRunNotPaused = errors.New("pipeline run is not paused")

	// ErrPipelinePolicyViolation is wrapped by the error naming the rule of the project's
	// pipeline policy that a definition breaks.
	ErrPipelinePolicyViolation = errors.New("pipeline policy violation")

	// ErrPipelineDisabled is returned when a disabled pipeline is started or retried.
	ErrPipelineDisabled = errors.New("pipeline is disabled")

	// ErrPipelineRunLimit is returned when a pipeline already has as many running
	// runs as max_concurrent_runs, or skip_if_running for a scheduled run, allows.
	ErrPipelineRunLimit = errors.New("pipeline run limit")

	// ErrCanaryNotFound is returned when no active canary deployment exists.
	ErrCanaryNotFound = errors.New("no active canary deployment found")
	// ErrChainRefused marks a chained start that was refused for a reason a later
	// attempt would meet again.
	ErrChainRefused = errors.New("chain refused")
)

// PipelineRunLimitReached is the refusal of a run that would exceed limit. It
// matches ErrPipelineRunLimit.
func PipelineRunLimitReached(pipelineID string, limit int) error {
	return fmt.Errorf("pipeline %s: max concurrent runs (%d) reached: %w", pipelineID, limit, ErrPipelineRunLimit)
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
	return "unsupported update field: " + e.Field
}

// ConfigError is returned when configuration validation fails.
type ConfigError struct {
	Field   string
	Message string
}

func (e *ConfigError) Error() string {
	return fmt.Sprintf("config %s: %s", e.Field, e.Message)
}
