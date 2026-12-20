package domain

import (
	"encoding/json"
	"time"
)

// The most rows a debug bundle holds of each part. The newest are kept, but of events the oldest: the
// timeline of a run stops taking events at this number itself, and keeps the move that ended the run.
const (
	DebugBundleAttempts          = 1_000
	DebugBundleEvents            = 10_000
	DebugBundleCheckpoints       = 1_000
	DebugBundleOutputs           = 10_000
	DebugBundleResourceSnapshots = 1_000
	DebugBundleSteps             = 10_000
	DebugBundleStepRuns          = 10_000
	DebugBundleStepDecisions     = 10_000
)

// DebugBundleSchemaVersion is the version of the fields of a DebugBundle.
const DebugBundleSchemaVersion = 1

// DebugBundle is what is stored of one run, read in one moment, with each part in time order. A part that
// a run of its kind does not have is an empty list.
type DebugBundle struct {
	SchemaVersion int       `json:"schema_version" doc:"The version of the fields of a bundle. It changes when a reader of an older bundle would read a field wrong."`
	ReadAt        time.Time `json:"read_at" doc:"When the bundle was read. Every part is as it was at this moment."`
	Kind          RunKind   `json:"kind" enum:"job,workflow,pipeline,agent,external"`
	// InProgress is true while the run can still change.
	InProgress        bool                   `json:"in_progress" doc:"True for a run that has not ended: the bundle is what is stored so far."`
	Run               *JobRun                `json:"run,omitempty" doc:"The run. Absent for a run of a pipeline."`
	PipelineRun       *PipelineRun           `json:"pipeline_run,omitempty" doc:"The run of a pipeline. Absent for every other run."`
	Attempts          []RunAttempt           `json:"attempts" doc:"The attempts of the run, at most the newest 1,000."`
	Steps             []WorkflowJournalStep  `json:"steps" doc:"The step journal of a workflow run, at most the newest 10,000 steps."`
	StepRuns          []PipelineStepRun      `json:"step_runs" doc:"The step runs of a pipeline run, at most the newest 10,000."`
	StepDecisions     []PipelineStepDecision `json:"step_decisions" doc:"What Strait decided about the steps of a pipeline run, at most the newest 10,000."`
	Events            []RunEvent             `json:"events" doc:"The timeline of the run. It stops at 10,000 events, after which only the move that ended the run is kept."`
	Outputs           []RunOutput            `json:"outputs" doc:"At most the newest 10,000."`
	Checkpoints       []RunCheckpoint        `json:"checkpoints" doc:"At most the newest 1,000."`
	ResourceSnapshots []RunResourceSnapshot  `json:"resource_snapshots" doc:"The samples stored while debug mode was on, at most the newest 1,000."`
	Truncated         []DebugTruncation      `json:"truncated" doc:"The parts that do not hold everything. Empty when the bundle is whole."`
	Notes             []DebugNote            `json:"notes" doc:"What a reader has to know to read the bundle right."`
}

// DebugWord is a word that Strait chose, which redaction passes as it is.
type DebugWord string

// RunAttempt is one attempt of a run.
type RunAttempt struct {
	Attempt int `json:"attempt"`
	// Outcome is empty while the attempt runs.
	Outcome    DebugWord       `json:"outcome,omitempty" enum:"succeeded,failed,timed_out,canceled"`
	WorkerID   string          `json:"worker_id,omitempty"`
	HTTPStatus int             `json:"http_status,omitempty"`
	Error      string          `json:"error,omitempty"`
	DurationMs *int64          `json:"duration_ms,omitempty"`
	LateResult json.RawMessage `json:"late_result,omitempty" doc:"What the attempt answered after it had already ended."`
	StartedAt  time.Time       `json:"started_at"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`
}

// WorkflowJournalStep is one step that a workflow run saved.
type WorkflowJournalStep struct {
	StepKey string `json:"step_key"`
	Name    string `json:"name"`
	// Counter tells steps of one name apart.
	Counter    int             `json:"counter"`
	Branch     string          `json:"branch,omitempty"`
	Kind       string          `json:"kind"`
	State      DebugWord       `json:"status" enum:"running,waiting,completed,failed"`
	Attempt    int             `json:"attempt"`
	DecidedBy  string          `json:"decided_by,omitempty"`
	TimedOut   bool            `json:"timed_out,omitempty"`
	ChildRunID string          `json:"child_run_id,omitempty"`
	Result     json.RawMessage `json:"result,omitempty"`
	// ResultRef takes the place of Result when the value is kept in object storage.
	ResultRef *ValueRef      `json:"result_ref,omitempty"`
	Error     *DeclaredError `json:"error,omitempty"`
	StartedAt *time.Time     `json:"started_at,omitempty"`
	SavedAt   time.Time      `json:"saved_at"`
	NextTryAt *time.Time     `json:"next_try_at,omitempty"`
}

// Why a part of a debug bundle does not hold everything.
const (
	// DebugTruncatedLimit means the run has more rows than the bundle takes of the part.
	DebugTruncatedLimit DebugWord = "limit"
	// DebugTruncatedTimelineFull means the run had more events than its timeline keeps, so the rest was
	// never stored.
	DebugTruncatedTimelineFull DebugWord = "timeline_full"
	// DebugTruncatedSize means the bundle reached its largest size.
	DebugTruncatedSize DebugWord = "size"
)

// DebugTruncation says that a part of a bundle does not hold everything.
type DebugTruncation struct {
	Part    DebugWord `json:"part" enum:"attempts,steps,step_runs,step_decisions,events,outputs,checkpoints,resource_snapshots"`
	LeftOut int       `json:"left_out" doc:"How many rows are missing."`
	Reason  DebugWord `json:"reason" enum:"limit,timeline_full,size"`
}

// DebugNoteCaptureStartedLate says that debug mode was turned on after the run had started.
const DebugNoteCaptureStartedLate DebugWord = "capture_started_late"

// DebugNote is something a reader of a bundle has to know.
type DebugNote struct {
	Code    DebugWord  `json:"code" enum:"capture_started_late"`
	Message string     `json:"message"`
	At      *time.Time `json:"at,omitempty"`
}
