package workflows

import (
	"encoding/json"
	"time"

	"strait/internal/domain"
)

// The JSON form of the messages of protocol 1.0 that carry steps, as apps/strait/protocol/workflow/v1/schemas has
// them. A field that is absent and one that is null are different: Result is nil when the step returned nothing
// and the bytes null when it returned null.

// ProtocolVersion is the version of the workflow protocol this server speaks.
const ProtocolVersion = "1.0"

// SaveRequest is the body of POST /sdk/v1/runs/{run_id}/steps, and the fields of a StepSave on the stream.
type SaveRequest struct {
	// Met is set in the first save of a call only.
	Met   *int        `json:"met,omitempty"`
	Seen  int         `json:"seen,omitempty"`
	Steps []StepWrite `json:"steps"`

	// validJSON says the raw values of the steps were checked as JSON when the request was decoded, as
	// json.Unmarshal of a whole body does. A save from a stream carries bytes nobody checked.
	validJSON bool
}

// StepWrite is one step a save asks for.
type StepWrite struct {
	Branch    string           `json:"branch,omitempty"`
	Name      string           `json:"name"`
	Counter   int              `json:"counter,omitempty"`
	Type      string           `json:"type"`
	State     string           `json:"state"`
	Attempt   int              `json:"attempt,omitempty"`
	TookMs    int64            `json:"took_ms,omitempty"`
	Result    json.RawMessage  `json:"result,omitempty"`
	ResultRef *domain.ValueRef `json:"result_ref,omitempty"`
	Error     *StepError       `json:"error,omitempty"`
	Retry     json.RawMessage  `json:"retry,omitempty"`
	Wait      json.RawMessage  `json:"wait,omitempty"`
	Branches  json.RawMessage  `json:"branches,omitempty"`
	DecidedBy string           `json:"decided_by,omitempty"`
}

// StepError is the error of a step or of a call.
type StepError struct {
	Type         string          `json:"type,omitempty"`
	Message      string          `json:"message"`
	Retry        *bool           `json:"retry,omitempty"`
	RetryAfterMs int64           `json:"retry_after_ms,omitempty"`
	Data         json.RawMessage `json:"data,omitempty"`
	// Reason is set by Strait only.
	Reason string `json:"reason,omitempty"`
	Cut    bool   `json:"cut,omitempty"`
}

// SaveReply is the answer to a save that was taken.
type SaveReply struct {
	Saved    []SavedStep   `json:"saved"`
	Resolved []JournalStep `json:"resolved,omitempty"`
	Seen     int           `json:"seen,omitempty"`
	More     bool          `json:"more,omitempty"`
	Pause    bool          `json:"pause,omitempty"`
}

// SavedStep is a row of the journal as it is after a save. The client goes on with it, not with what it sent.
type SavedStep struct {
	Fresh     bool             `json:"fresh,omitempty"`
	State     string           `json:"state"`
	Attempt   int              `json:"attempt,omitempty"`
	Result    json.RawMessage  `json:"result,omitempty"`
	ResultRef *domain.ValueRef `json:"result_ref,omitempty"`
	Error     *StepError       `json:"error,omitempty"`
	RetryInMs *int64           `json:"retry_in_ms,omitempty"`
	DecidedBy string           `json:"decided_by,omitempty"`
	TimedOut  bool             `json:"timed_out,omitempty"`
	Child     *ChildRun        `json:"child,omitempty"`
}

// JournalStep is one row of a journal, in a call, a page or the resolved rows of a reply.
type JournalStep struct {
	Branch    string           `json:"branch,omitempty" doc:"The parallel branch the step is in"`
	Name      string           `json:"name"`
	Counter   int              `json:"counter,omitempty" doc:"Tells the steps of one name apart. Absent for the first"`
	Type      string           `json:"type" enum:"run,sleep,sleep_until,wait_for_event,invoke,select,race,all,patched,defer,cleanup" doc:"What the step is"`
	State     string           `json:"state" enum:"running,waiting,completed,failed" doc:"running is a failed step with tries left. waiting is an open wait"`
	Attempt   int              `json:"attempt,omitempty" doc:"The tries that were saved"`
	Result    json.RawMessage  `json:"result,omitempty" doc:"What the step returned. Absent together with result_ref when it returned nothing, which is not null"`
	ResultRef *domain.ValueRef `json:"result_ref,omitempty" doc:"In place of result for a value that is kept in object storage"`
	Error     *StepError       `json:"error,omitempty"`
	RetryInMs *int64           `json:"retry_in_ms,omitempty" doc:"For a running step: how long until its next try, counted from this answer"`
	Order     int              `json:"order,omitempty" doc:"The place of a defer among the defers of the run"`
	DecidedBy string           `json:"decided_by,omitempty" doc:"The branch or wait that decided a race or a select"`
	TimedOut  bool             `json:"timed_out,omitempty"`
	Child     *ChildRun        `json:"child,omitempty" doc:"The run that an invoke started"`
}

// ChildRun is the run an invoke started.
type ChildRun struct {
	RunID string `json:"run_id"`
	State string `json:"state,omitempty"`
}

// StepsPage is the answer of GET /sdk/v1/runs/{run_id}/steps.
type StepsPage struct {
	Steps []JournalStep `json:"steps"`
	Next  string        `json:"next,omitempty"`
	Seen  int           `json:"seen,omitempty"`
	More  bool          `json:"more,omitempty"`
}

// ErrorBody is the body of a refused request under /sdk/v1/runs/{run_id}/steps.
type ErrorBody struct {
	Error     ErrorDetail `json:"error"`
	RequestID string      `json:"request_id,omitempty"`
}

// ErrorDetail names what was refused. Its message never holds a value of the request.
type ErrorDetail struct {
	Code         string `json:"code"`
	Message      string `json:"message"`
	Field        string `json:"field,omitempty"`
	RetryAfterMs int64  `json:"retry_after_ms,omitempty"`
}

// msPointer returns d in milliseconds, for a field that is sent even when it is 0.
func msPointer(d time.Duration) *int64 {
	ms := max(d.Milliseconds(), 0)
	return &ms
}
