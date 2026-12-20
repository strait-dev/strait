package domain

import (
	"encoding/json"
	"time"
)

// RunTarget is what a run executes: a job, a pipeline or a workflow, in the version the run is pinned to.
type RunTarget struct {
	Kind RunKind
	// ID is empty for an external run, which has no definition.
	ID string
	// Version is the number of the job or pipeline version, and 0 for a workflow, whose versions have none.
	Version int
	// VersionID is empty for a run from before versions had ids.
	VersionID string
	// CodeVersion is the name the customer gave the version of a workflow.
	CodeVersion string
}

// Run is a run of any kind. The fields outside the blocks mean the same for every kind.
type Run struct {
	ID        string
	Kind      RunKind
	Target    RunTarget
	ProjectID string
	// EnvironmentID is the environment the run is pinned to. Empty is the whole project.
	EnvironmentID string
	Status        RunStateName
	FailureReason FailureReason
	Error         string
	TriggeredBy   string
	CreatedBy     string

	// ParentRunID is the run that started this one: the run that spawned or invoked it, or the pipeline run whose
	// step it is.
	ParentRunID   string
	ReplayOfRunID string
	// ScheduleID and ScheduleName are the schedule that started the run. They stay when it is deleted.
	ScheduleID   string
	ScheduleName string

	Tags     map[string]string
	Metadata map[string]string
	// TraceID is the W3C trace the run was created in, or empty.
	TraceID string
	// Payload is nil in a list. PayloadRef takes its place when the value is kept in object storage.
	Payload    json.RawMessage
	PayloadRef *ValueRef

	CreatedAt   time.Time
	ScheduledAt *time.Time
	StartedAt   *time.Time
	FinishedAt  *time.Time
	// DeadlineAt is when the run times out.
	DeadlineAt *time.Time

	// Call is set for every kind that Strait calls the customer for, which is all but a pipeline run.
	Call *RunCall
	// Pipeline is set for a pipeline run.
	Pipeline *RunPipeline
}

// TopLevel reports whether no other run started this one.
func (r *Run) TopLevel() bool { return r.ParentRunID == "" }

// RunCall is what a run has because Strait calls the customer's code for it.
type RunCall struct {
	Attempt      int
	MaxAttempts  int
	DispatchMode ExecutionMode
	QueueName    string
	Priority     int

	ConcurrencyKey string
	IdempotencyKey string
	BatchID        string
	// ExpiresAt is the end of the start window: a run still queued then ends expired.
	ExpiresAt     *time.Time
	NextRetryAt   *time.Time
	RetryingSince *time.Time
	HeartbeatAt   *time.Time

	// Result is nil in a list. ResultRef takes its place when the value is kept in object storage.
	Result        json.RawMessage
	ResultRef     *ValueRef
	DeclaredError *DeclaredError

	// PipelineStepRunID is the step of the pipeline run in ParentRunID that a job run does.
	PipelineStepRunID string
	// ContinuedFromRunID is the job run this one goes on from, LineageDepth runs after the first.
	ContinuedFromRunID  string
	LineageDepth        int
	DebugMode           bool
	TimeoutSecsOverride int
	ExecutionTrace      *ExecutionTrace
}

// RunPipeline is what only a pipeline run has.
type RunPipeline struct {
	// UndoStatus is empty for a run that has no undo.
	UndoStatus UndoState
	// WaitsForUndoOf is the run whose undo has to end before this replay starts.
	WaitsForUndoOf       string
	StepOverrides        []StepOverride
	MaxParallelSteps     int
	ExpectedCompletionAt *time.Time
	// ParentStepRunID is the step of the pipeline run in ParentRunID that started this one.
	ParentStepRunID string
}
