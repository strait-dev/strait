package workflowclient

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"time"
)

// Version is the version of the protocol this client speaks.
const Version = "1.0"

// timeLayout is how a time is written on the wire: UTC, to the millisecond.
const timeLayout = "2006-01-02T15:04:05.000Z"

// The types of steps.
const (
	typeRun        = "run"
	typeSleep      = "sleep"
	typeSleepUntil = "sleep_until"
	typeEvent      = "wait_for_event"
	typeInvoke     = "invoke"
	typeAll        = "all"
	typeRace       = "race"
	typeSelect     = "select"
	typePatched    = "patched"
	typeDefer      = "defer"
	typeCleanup    = "cleanup"
)

// The states of a step in the journal.
const (
	stateRunning   = "running"
	stateWaiting   = "waiting"
	stateCompleted = "completed"
	stateFailed    = "failed"
)

// The ways a call ends.
const (
	OutcomeCompleted   = "completed"
	OutcomeFailed      = "failed"
	OutcomeWaiting     = "waiting"
	OutcomeContinue    = "continue"
	OutcomeCodeChanged = "code_changed"
	OutcomeStopped     = "stopped"
	// OutcomeVersionGone exists on the worker stream only. Over HTTP it is a refusal.
	OutcomeVersionGone = "version_gone"
)

// The types below are the messages of the protocol as JSON. The stream carries the same fields, and
// convert.go turns one into the other. A field that may be absent has omitzero: omitempty would also
// drop a result that is null, which is not the same as no result.

// Call is what Strait sends to have a run go on.
type Call struct {
	Protocol       string         `json:"protocol"`
	RunID          string         `json:"run_id"`
	Workflow       string         `json:"workflow"`
	CodeVersion    string         `json:"code_version"`
	Claim          int64          `json:"claim"`
	Attempt        int64          `json:"attempt"`
	IdempotencyKey string         `json:"idempotency_key"`
	BudgetMS       int64          `json:"budget_ms"`
	TimeoutMS      int64          `json:"timeout_ms"`
	Deadline       string         `json:"deadline,omitzero"`
	Input          jsontext.Value `json:"input,omitzero"`
	InputRef       *ValueRef      `json:"input_ref,omitzero"`
	Journal        []Row          `json:"journal"`
	Steps          int            `json:"steps"`
	Next           string         `json:"next,omitzero"`
	Seen           int            `json:"seen,omitzero"`
	Limits         CallLimits     `json:"limits"`
	Cleanup        *CleanupOf     `json:"cleanup,omitzero"`
}

// CallLimits are the limits of the project that the run belongs to.
type CallLimits struct {
	InlineBytes int `json:"inline_bytes"`
	Steps       int `json:"steps"`
	Branches    int `json:"branches"`
}

// CleanupOf is the run whose cleanups a call carries out. The journal of the call is then that of the
// cleanup run.
type CleanupOf struct {
	RunID   string `json:"run_id"`
	Journal []Row  `json:"journal"`
	Steps   int    `json:"steps"`
	Next    string `json:"next,omitzero"`
}

// ValueRef points to a value in object storage.
type ValueRef struct {
	Key    string `json:"key"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// Row is one row of a step journal.
type Row struct {
	Branch    string         `json:"branch,omitzero"`
	Name      string         `json:"name"`
	Counter   int            `json:"counter,omitzero"`
	Type      string         `json:"type"`
	State     string         `json:"state"`
	Attempt   int            `json:"attempt,omitzero"`
	Result    jsontext.Value `json:"result,omitzero"`
	ResultRef *ValueRef      `json:"result_ref,omitzero"`
	Error     *ErrorBody     `json:"error,omitzero"`
	RetryInMS *int64         `json:"retry_in_ms,omitzero"`
	Order     int            `json:"order,omitzero"`
	DecidedBy string         `json:"decided_by,omitzero"`
	TimedOut  bool           `json:"timed_out,omitzero"`
	Child     *ChildRun      `json:"child,omitzero"`
}

func (r *Row) id() stepID { return stepID{branch: r.Branch, name: r.Name, counter: r.Counter} }

func (r *Row) final() bool { return r.State == stateCompleted || r.State == stateFailed }

// tries is how many tries of the step are saved.
func (r *Row) tries() int { return max(r.Attempt, 1) }

// ChildRun is the run that an invoke started.
type ChildRun struct {
	RunID string `json:"run_id"`
	State string `json:"state,omitzero"`
}

// ErrorBody is an error on the wire. Error is what customer code sees of it.
type ErrorBody struct {
	Type         string         `json:"type,omitzero"`
	Message      string         `json:"message"`
	Retry        *bool          `json:"retry,omitzero"`
	RetryAfterMS int64          `json:"retry_after_ms,omitzero"`
	Data         jsontext.Value `json:"data,omitzero"`
	Reason       string         `json:"reason,omitzero"`
	Cut          bool           `json:"cut,omitzero"`
}

// SaveRequest saves steps of one call, all of them or none.
type SaveRequest struct {
	Met   *int        `json:"met,omitzero"`
	Seen  int         `json:"seen,omitzero"`
	Steps []StepWrite `json:"steps"`
}

// StepWrite is one step of a SaveRequest.
type StepWrite struct {
	Branch    string               `json:"branch,omitzero"`
	Name      string               `json:"name"`
	Counter   int                  `json:"counter,omitzero"`
	Type      string               `json:"type"`
	State     string               `json:"state"`
	Attempt   int                  `json:"attempt,omitzero"`
	TookMS    int64                `json:"took_ms,omitzero"`
	Result    jsontext.Value       `json:"result,omitzero"`
	ResultRef *ValueRef            `json:"result_ref,omitzero"`
	Error     *ErrorBody           `json:"error,omitzero"`
	Retry     jsontext.Value       `json:"retry,omitzero"`
	Wait      *WaitBody            `json:"wait,omitzero"`
	Branches  map[string]*WaitBody `json:"branches,omitzero"`
	DecidedBy string               `json:"decided_by,omitzero"`
}

func (w *StepWrite) id() stepID { return stepID{branch: w.Branch, name: w.Name, counter: w.Counter} }

// WaitBody is one wait: exactly one of MS, Until, Event and Invoke is set.
type WaitBody struct {
	MS        *int64         `json:"ms,omitzero"`
	Until     string         `json:"until,omitzero"`
	Event     string         `json:"event,omitzero"`
	Filter    jsontext.Value `json:"filter,omitzero"`
	Invoke    *InvokeBody    `json:"invoke,omitzero"`
	Input     jsontext.Value `json:"input,omitzero"`
	InputRef  *ValueRef      `json:"input_ref,omitzero"`
	TimeoutMS int64          `json:"timeout_ms,omitzero"`
}

// InvokeBody names what an invoke starts.
type InvokeBody struct {
	Kind    string `json:"kind"`
	Slug    string `json:"slug"`
	Version string `json:"version,omitzero"`
}

// SaveReply is the answer to a SaveRequest that was saved.
type SaveReply struct {
	Saved    []SavedStep `json:"saved"`
	Resolved []Row       `json:"resolved,omitzero"`
	Seen     int         `json:"seen,omitzero"`
	More     bool        `json:"more,omitzero"`
	Pause    bool        `json:"pause,omitzero"`
}

// SavedStep is a row as it is in the journal now. The client goes on with it.
type SavedStep struct {
	Fresh     bool           `json:"fresh,omitzero"`
	State     string         `json:"state"`
	Attempt   int            `json:"attempt,omitzero"`
	Result    jsontext.Value `json:"result,omitzero"`
	ResultRef *ValueRef      `json:"result_ref,omitzero"`
	Error     *ErrorBody     `json:"error,omitzero"`
	RetryInMS *int64         `json:"retry_in_ms,omitzero"`
	DecidedBy string         `json:"decided_by,omitzero"`
	TimedOut  bool           `json:"timed_out,omitzero"`
	Child     *ChildRun      `json:"child,omitzero"`
}

// Page is a part of a journal.
type Page struct {
	Steps []Row  `json:"steps"`
	Next  string `json:"next,omitzero"`
	Seen  int    `json:"seen,omitzero"`
	More  bool   `json:"more,omitzero"`
}

// Outcome is how a call ended.
type Outcome struct {
	Protocol  string         `json:"protocol"`
	Outcome   string         `json:"outcome"`
	Met       *int           `json:"met,omitzero"`
	Output    jsontext.Value `json:"output,omitzero"`
	OutputRef *ValueRef      `json:"output_ref,omitzero"`
	Blocked   []string       `json:"blocked,omitzero"`
	Error     *ErrorBody     `json:"error,omitzero"`
	Step      string         `json:"step,omitzero"`
	Message   string         `json:"message,omitzero"`
	// CodeVersion is set for OutcomeVersionGone, which is never sent as JSON.
	CodeVersion string `json:"-"`
}

// Refusal says that the call did not run.
type Refusal struct {
	Protocol       string `json:"protocol"`
	Refusal        string `json:"refusal"`
	Message        string `json:"message,omitzero"`
	CodeVersion    string `json:"code_version,omitzero"`
	MinimumVersion string `json:"minimum_version,omitzero"`
	MaximumVersion string `json:"maximum_version,omitzero"`
}

// errorAnswer is every answer of Strait that is not 2xx.
type errorAnswer struct {
	Error struct {
		Code           string `json:"code"`
		Message        string `json:"message"`
		RetryAfterMS   int64  `json:"retry_after_ms"`
		MinimumVersion string `json:"minimum_version"`
		MaximumVersion string `json:"maximum_version"`
	} `json:"error"`
}

// decode reads one message. Names are case sensitive, a field that is not known is ignored, and of two
// members with one name the last one counts. Text that is not UTF-8 is an error.
func decode(body []byte, into any) error {
	return json.Unmarshal(body, into, jsontext.AllowDuplicateNames(true))
}

// encode writes one message. The bytes of the values in it stay as their sender wrote them, apart from
// space between tokens.
func encode(message any) ([]byte, error) {
	return json.Marshal(message, jsontext.AllowDuplicateNames(true), json.Deterministic(true))
}

func formatTime(t time.Time) string { return t.UTC().Format(timeLayout) }

// parseTime reads a time as the protocol writes it, and no other form of RFC 3339.
func parseTime(text string) (time.Time, error) { return time.Parse(timeLayout, text) }
