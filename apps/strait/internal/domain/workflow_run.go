package domain

import (
	"encoding/json"
	"time"
)

// WorkflowRun is a run of kind workflow: one row of runs, pinned to one code version of its
// workflow for its whole life.
type WorkflowRun struct {
	ID            string
	ProjectID     string
	EnvironmentID string
	WorkflowID    string
	// VersionID and CodeVersion are the version the run is pinned to.
	VersionID   string
	CodeVersion string
	State       RunStateName
	Attempt     int
	// MaxAttempts is how many calls in a row may fail and save nothing.
	MaxAttempts    int
	DispatchMode   ExecutionMode
	QueueName      string
	Priority       int
	ConcurrencyKey string
	IdempotencyKey string
	Payload        json.RawMessage
	// PayloadRef is the input when it is kept in object storage, in place of Payload.
	PayloadRef  *ValueRef
	TriggeredBy string
	CreatedBy   string
	ScheduledAt *time.Time
	// ExpiresAt is the start window: a run still queued then ends expired, with no call.
	ExpiresAt *time.Time
	// DeadlineAt is when the run times out, from the run timeout of its version.
	DeadlineAt *time.Time
	CreatedAt  time.Time
	// TraceID is the trace the run was created in, or empty.
	TraceID string
}
