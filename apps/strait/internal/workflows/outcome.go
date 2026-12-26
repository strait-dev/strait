package workflows

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/store"
)

// The outcomes of a call, as serve() or a worker ends it.
const (
	OutcomeCompleted   = "completed"
	OutcomeFailed      = "failed"
	OutcomeWaiting     = "waiting"
	OutcomeContinue    = "continue"
	OutcomeCodeChanged = "code_changed"
	OutcomeStopped     = "stopped"
	// OutcomeVersionGone is an outcome on the worker stream and a refusal over HTTP.
	OutcomeVersionGone = "version_gone"
)

// The refusals of serve(): it ran no code.
const (
	RefusalInvalidSignature    = "invalid_signature"
	RefusalStaleSignature      = "stale_signature"
	RefusalInvalidCall         = "invalid_call"
	RefusalProtocolUnsupported = "protocol_unsupported"
	RefusalUnknownWorkflow     = "unknown_workflow"
	RefusalDuplicateCall       = "duplicate_call"
	RefusalVersionGone         = "version_gone"
)

// MaxOutcomeBytes is the most an answer of serve() may have.
const MaxOutcomeBytes = 1 << 20

// Outcome is how a call ended, the 200 answer of serve() or TaskResult.workflow_outcome.
type Outcome struct {
	Protocol  string           `json:"protocol"`
	Outcome   string           `json:"outcome"`
	Met       *int             `json:"met,omitempty"`
	Output    json.RawMessage  `json:"output,omitempty"`
	OutputRef *domain.ValueRef `json:"output_ref,omitempty"`
	Blocked   []string         `json:"blocked,omitempty"`
	Error     *StepError       `json:"error,omitempty"`
	Step      string           `json:"step,omitempty"`
	Message   string           `json:"message,omitempty"`
	// CodeVersion is the version a worker runs, with version_gone.
	CodeVersion string `json:"code_version,omitempty"`
}

// Refusal is the answer of serve() that ran no code.
type Refusal struct {
	Protocol       string `json:"protocol"`
	Refusal        string `json:"refusal"`
	Message        string `json:"message,omitempty"`
	CodeVersion    string `json:"code_version,omitempty"`
	MinimumVersion string `json:"minimum_version,omitempty"`
	MaximumVersion string `json:"maximum_version,omitempty"`
}

// errBadOutcome is an answer that is no valid outcome: the call failed.
var errBadOutcome = errors.New("the answer is not a valid outcome")

// ParseOutcome reads an outcome and checks the fields each outcome must and must not have (PROTO-040). A body that
// holds a field twice is refused, so an answer cannot carry two outcomes.
func ParseOutcome(body []byte) (*Outcome, error) {
	if len(body) > MaxOutcomeBytes {
		return nil, fmt.Errorf("%w: larger than %d bytes", errBadOutcome, MaxOutcomeBytes)
	}
	if err := checkJSON(body); err != nil {
		return nil, fmt.Errorf("%w: %w", errBadOutcome, err)
	}
	if duplicateTopLevelKey(body) {
		return nil, fmt.Errorf("%w: a field occurs twice", errBadOutcome)
	}
	var out Outcome
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("%w: %w", errBadOutcome, err)
	}
	if err := out.check(); err != nil {
		return nil, fmt.Errorf("%w: %w", errBadOutcome, err)
	}
	return &out, nil
}

// The fields of an outcome that some outcomes need and others must not have.
const (
	fieldMet     = "met"
	fieldOutput  = "output"
	fieldBlocked = "blocked"
	fieldError   = "error"
	fieldStep    = "step"
)

// outcomeFields says which fields each outcome needs and which it must not have.
var outcomeFields = map[string]struct{ need, forbid []string }{
	OutcomeCompleted:   {need: []string{fieldMet}, forbid: []string{fieldBlocked, fieldError, fieldStep}},
	OutcomeFailed:      {need: []string{fieldMet, fieldError}, forbid: []string{fieldBlocked, fieldOutput}},
	OutcomeWaiting:     {need: []string{fieldMet, fieldBlocked}, forbid: []string{fieldError, fieldStep, fieldOutput}},
	OutcomeContinue:    {need: []string{fieldMet}, forbid: []string{fieldBlocked, fieldError, fieldStep, fieldOutput}},
	OutcomeCodeChanged: {forbid: []string{fieldBlocked, fieldStep, fieldOutput}},
	OutcomeStopped:     {forbid: []string{fieldBlocked, fieldStep, fieldOutput}},
	OutcomeVersionGone: {},
}

func (o *Outcome) check() error {
	if o.Protocol == "" {
		return errors.New("protocol is missing")
	}
	if o.Output != nil && o.OutputRef != nil {
		return errors.New("output and output_ref together")
	}
	rules, known := outcomeFields[o.Outcome]
	if !known {
		return fmt.Errorf("unknown outcome %q", o.Outcome)
	}
	if o.Outcome == OutcomeVersionGone && o.CodeVersion == "" {
		return errors.New("version_gone names the code version that runs")
	}
	has := map[string]bool{
		fieldMet: o.Met != nil, fieldOutput: o.Output != nil || o.OutputRef != nil, fieldBlocked: len(o.Blocked) > 0,
		fieldError: o.Error != nil, fieldStep: o.Step != "",
	}
	for _, field := range rules.need {
		if !has[field] {
			return fmt.Errorf("%s needs %s", o.Outcome, field)
		}
	}
	for _, field := range rules.forbid {
		if has[field] {
			return fmt.Errorf("%s has no %s", o.Outcome, field)
		}
	}
	return o.checkValues()
}

// checkValues checks the values of the fields an outcome has.
func (o *Outcome) checkValues() error {
	if o.Met != nil && *o.Met < 0 {
		return errors.New("met must not be negative")
	}
	if len(o.Output) > MaxInlineResult {
		return errors.New("an inline output has at most 256 KiB")
	}
	keys := o.Blocked
	if o.Step != "" {
		keys = append(slices.Clip(keys), o.Step)
	}
	for _, key := range keys {
		if _, err := parseStepKey(key); err != nil {
			return err
		}
	}
	if o.Error != nil {
		return checkStepError(o.Error)
	}
	return nil
}

// ParseRefusal reads the answer of serve() that ran no code.
func ParseRefusal(body []byte) (*Refusal, error) {
	if len(body) > MaxOutcomeBytes || !json.Valid(body) {
		return nil, fmt.Errorf("%w: a refusal is JSON", errBadOutcome)
	}
	var out Refusal
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("%w: %w", errBadOutcome, err)
	}
	switch out.Refusal {
	case RefusalInvalidSignature, RefusalStaleSignature, RefusalInvalidCall, RefusalProtocolUnsupported,
		RefusalUnknownWorkflow, RefusalDuplicateCall:
	case RefusalVersionGone:
		if out.CodeVersion == "" {
			return nil, fmt.Errorf("%w: version_gone names the code version that runs", errBadOutcome)
		}
	default:
		return nil, fmt.Errorf("%w: unknown refusal %q", errBadOutcome, out.Refusal)
	}
	return &out, nil
}

// parseStepKey reads a step key: 32 lower case hex digits.
func parseStepKey(key string) (uuid.UUID, error) {
	if len(key) != 32 || strings.ToLower(key) != key {
		return uuid.Nil, fmt.Errorf("step key %q is not 32 lower case hex digits", key)
	}
	raw, err := hex.DecodeString(key)
	if err != nil {
		return uuid.Nil, fmt.Errorf("step key %q is not 32 lower case hex digits", key)
	}
	return uuid.UUID(raw), nil
}

// KeyText is the step key as the wire has it.
func KeyText(key uuid.UUID) string { return hex.EncodeToString(key[:]) }

// duplicateTopLevelKey reports whether an object names a field twice.
func duplicateTopLevelKey(body []byte) bool {
	decoder := json.NewDecoder(bytes.NewReader(body))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return false
	}
	seen := map[string]bool{}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return false
		}
		name, _ := token.(string)
		if seen[name] {
			return true
		}
		seen[name] = true
		var skip json.RawMessage
		if err := decoder.Decode(&skip); err != nil {
			return false
		}
	}
	return false
}

// CallEnd is how a call ended, as the engine saw it: an outcome, a refusal, or a failed call.
type CallEnd struct {
	Outcome *Outcome
	Refusal *Refusal
	// Failure is why a call failed without an answer: a crash, a timeout, no connection or a bad answer.
	Failure       error
	FailureReason domain.FailureReason
	// NotReached is set when the app was not there to answer, as during a restart. The failure reason unreachable
	// says less: it also covers an app that answered 500 or ran out of time.
	NotReached bool
	// Final is a move decided before the call was sent, for a run that breaks a limit no other call can meet. It
	// is not counted as an empty call and not turned into a pause.
	Final *store.WorkflowCallMove
	// Unserved is set when the call reached no worker. No code ran, so it is no empty call.
	Unserved *Unserved
}

// Unserved is why the call of a run on workers reached none of them.
type Unserved struct {
	// Gone says that no connected worker has had the run's code version for a minute while Other has been
	// served for as long: the run is answered version_gone, naming Other. Otherwise the version may still
	// come, or the workers that have it were busy, and the run waits 1 s doubling to 60 s.
	Gone  bool
	Other string
}

// sent reports that the call went out, so it costs what a call costs: not a move decided before it, not a call
// that reached no worker, and not one that failed before its request was sent (specs/budgets, WfCallEnd).
func (c CallEnd) sent() bool {
	return c.Final == nil && c.Unserved == nil && (c.Failure == nil || c.FailureReason != domain.FailureReasonSystemError)
}

// steps returns the keys of the rows the end of the call looks at.
func (c CallEnd) steps() []uuid.UUID {
	if c.Outcome == nil {
		return nil
	}
	var keys []uuid.UUID
	for _, text := range c.Outcome.Blocked {
		if key, err := parseStepKey(text); err == nil {
			keys = append(keys, key)
		}
	}
	if key, err := parseStepKey(c.Outcome.Step); err == nil && c.Outcome.Step != "" {
		keys = append(keys, key)
	}
	return keys
}

// decider decides the move of a call's end from the state of its run under the lock (specs/workflowcall).
type decider struct {
	end    CallEnd
	policy stepPolicy
	now    time.Time
	random float64
	// gone is the policy of the workflow when the code of the run's version is gone, as the call read it when it
	// started. The store reads it again under the lock of the run for a version_gone end (goneFor).
	gone domain.VersionGonePolicy
}

// decide returns the move. A run the call no longer holds is left alone.
func (d decider) decide(state store.WorkflowCallState) store.WorkflowCallMove {
	if !state.Held {
		return store.WorkflowCallMove{}
	}
	switch {
	case d.end.Final != nil:
		return *d.end.Final
	case d.end.Unserved != nil:
		return d.unserved(state, *d.end.Unserved)
	case d.end.Outcome != nil:
		return d.pausable(state, d.decideOutcome(state))
	case d.end.Refusal != nil:
		return d.pausable(state, d.decideRefusal(state))
	default:
		return d.pausable(state, d.failedCall(state, d.end.FailureReason, errorText(d.end.Failure)))
	}
}

func errorText(err error) string {
	if err == nil {
		return "the call failed"
	}
	return err.Error()
}

// pausable turns a move that sends the run back to wait or to the queue into a pause, when one was asked for
// while the call ran (specs/workflowcall, rule 4).
func (d decider) pausable(state store.WorkflowCallState, move store.WorkflowCallMove) store.WorkflowCallMove {
	if state.PauseRequested && (move.To == domain.RunStateQueued || move.To == domain.RunStateWaiting) {
		move.To, move.DueAt = domain.RunStatePaused, nil
	}
	return move
}

func (d decider) decideOutcome(state store.WorkflowCallState) store.WorkflowCallMove {
	o := d.end.Outcome
	switch o.Outcome {
	case OutcomeCompleted:
		return d.decideCompleted(state, o)
	case OutcomeFailed:
		return d.decideFailed(state, o)
	case OutcomeWaiting:
		return d.decideWaiting(state, o)
	case OutcomeContinue:
		if !state.Saved && !state.PauseRequested {
			return d.failedCall(state, domain.FailureReasonJobError, "the call ended with continue and saved nothing")
		}
		return store.WorkflowCallMove{To: domain.RunStateQueued}
	case OutcomeCodeChanged:
		return codeChangedMove("the code of the workflow no longer matches the saved steps")
	case OutcomeVersionGone:
		return d.versionGone(state, o.CodeVersion)
	default:
		// Stopped: the client gave up, and the claim is still current.
		return d.failedCall(state, domain.FailureReasonJobError, "the call stopped: "+o.Message)
	}
}

// decideCompleted ends a run whose function returned, with its output when the database can hold it.
func (d decider) decideCompleted(state store.WorkflowCallState, o *Outcome) store.WorkflowCallMove {
	if move, changed := d.endCheck(state); changed {
		return move
	}
	if o.Output != nil {
		if err := domain.CheckStorableJSON(o.Output); err != nil {
			return unstorableEnd("the output of the workflow cannot be stored: " + err.Error())
		}
	}
	return store.WorkflowCallMove{To: domain.RunStateCompleted, Result: o.Output, ResultRef: o.OutputRef}
}

// unstorableEnd fails a run whose call ended with a value the database cannot hold. Another call would
// go through the same journal and give the same value, so the run ends at once.
func unstorableEnd(message string) store.WorkflowCallMove {
	return store.WorkflowCallMove{To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable, Error: message}
}

// decideFailed ends a run whose function threw. With step, the step used its tries already, and the same journal
// would throw the same error again, so the run ends at once. An error that says retry false ends it too.
func (d decider) decideFailed(state store.WorkflowCallState, o *Outcome) store.WorkflowCallMove {
	if state.Cleanup {
		if move, ok := cleanupFailed(o); ok {
			return move
		}
	}
	if o.Step != "" {
		key, _ := parseStepKey(o.Step)
		if row, ok := state.Steps[key]; !ok || row.State != StepFailed {
			return d.failedCall(state, domain.FailureReasonJobError, "the call named a failed step that the journal does not hold")
		}
		return endFailed(o.Error)
	}
	if o.Error.Retry != nil && !*o.Error.Retry {
		return endFailed(o.Error)
	}
	return d.failedCall(state, domain.FailureReasonJobError, o.Error.Message)
}

// endFailed ends a run with the error that left its function. A type of the customer with retry false is a
// failure the customer chose; everything else goes to the dead letter queue for a person. An error whose typed
// form cannot be stored declares nothing, as on the job path, so it goes to the dead letter queue too.
func endFailed(e *StepError) store.WorkflowCallMove {
	declared := declaredOf(e)
	if declared != nil && !strings.HasPrefix(e.Type, "strait.") && e.Retry != nil && !*e.Retry {
		return store.WorkflowCallMove{To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable, Error: e.Message, Declared: declared}
	}
	return store.WorkflowCallMove{To: domain.RunStateDeadLetter, Reason: domain.FailureReasonJobError, Error: e.Message, Declared: declared}
}

// declaredOf is the typed error of a run's end, in the form the declared_error column takes, or nil when the error
// has no type or that form cannot be stored. The protocol checks an error as JSON, and jsonb refuses more: the
// escape of a NUL in the message or the data, half of a surrogate pair, a number without end. A move that carried
// one would fail the end of the call on every try, and the run would be called again for ever.
func declaredOf(e *StepError) *domain.DeclaredError {
	if e == nil || e.Type == "" {
		return nil
	}
	declared, err := domain.NewDeclaredError(domain.DeclaredError{
		Type: e.Type, Message: e.Message, Retry: e.Retry, RetryAfterMs: e.RetryAfterMs, Data: e.Data,
	})
	if err != nil {
		return nil //nolint:nilerr // an error jsonb cannot store is not declared: the call ends as a dead letter instead
	}
	return declared
}

// decideWaiting sends to sleep a run whose every branch is blocked. It looks at the blocked rows again under the
// lock: one that resolved queues the run at once, and a failed try queues it for when its next try may start
// (specs/workflowcall, rule 3).
func (d decider) decideWaiting(state store.WorkflowCallState, o *Outcome) store.WorkflowCallMove {
	var retryAt *time.Time
	waits := 0
	for _, text := range o.Blocked {
		key, _ := parseStepKey(text)
		row, ok := state.Steps[key]
		switch {
		case !ok:
			return d.failedCall(state, domain.FailureReasonJobError, "the call is blocked on a step the journal does not hold")
		case row.State == StepCompleted || row.State == StepFailed:
			return store.WorkflowCallMove{To: domain.RunStateQueued}
		case row.State == StepRunning:
			at := d.now
			if row.NextTry != nil {
				at = *row.NextTry
			}
			if retryAt == nil || at.Before(*retryAt) {
				retryAt = &at
			}
		default:
			waits++
		}
	}
	if retryAt != nil {
		return store.WorkflowCallMove{To: domain.RunStateQueued, DueAt: retryAt}
	}
	if waits == 0 {
		return d.failedCall(state, domain.FailureReasonJobError, "the call is blocked on nothing")
	}
	return store.WorkflowCallMove{To: domain.RunStateWaiting}
}

func (d decider) decideRefusal(state store.WorkflowCallState) store.WorkflowCallMove {
	r := d.end.Refusal
	switch r.Refusal {
	case RefusalInvalidSignature, RefusalInvalidCall, RefusalProtocolUnsupported:
		// Another call would be refused the same way: the run ends, and a person looks at the endpoint.
		return store.WorkflowCallMove{
			To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable,
			Error: "the endpoint refused the call: " + r.Refusal,
		}
	case RefusalVersionGone:
		return d.versionGone(state, r.CodeVersion)
	default:
		return d.failedCall(state, domain.FailureReasonUnreachable, "the endpoint refused the call: "+r.Refusal)
	}
}

// failedCall counts a call that failed. A claim that saved a step made progress, so the run goes on with the same
// attempt and its empty calls are none. Otherwise the call is one more empty call in a row, and at the limit of
// the run the run goes to the dead letter queue (specs/workflowcall, rule 5).
func (d decider) failedCall(state store.WorkflowCallState, reason domain.FailureReason, message string) store.WorkflowCallMove {
	if state.Saved {
		return store.WorkflowCallMove{To: domain.RunStateQueued}
	}
	empty := EmptyCalls(state.Attempt, state.LastSavedAttempt)
	if reason == domain.FailureReasonNone {
		reason = domain.FailureReasonJobError
	}
	if empty >= d.emptyLimit(state.MaxAttempts) {
		return store.WorkflowCallMove{To: domain.RunStateDeadLetter, Reason: reason, Error: message}
	}
	due := d.now.Add(d.policy.Delay(empty, d.random))
	return store.WorkflowCallMove{To: domain.RunStateQueued, NextAttempt: true, DueAt: &due, Error: message}
}

// emptyLimit is how many empty calls in a row the run may make, this one included. An app that cannot be reached
// ran no code, so without a policy of the customer the run waits longer for it than for code that fails.
func (d decider) emptyLimit(maxAttempts int) int {
	if d.end.NotReached && d.policy.Default && maxAttempts == domain.DefaultWorkflowAttempts {
		return domain.DefaultWorkflowUnreachedAttempts
	}
	return max(maxAttempts, 1)
}

// EmptyCalls is the number of calls in a row that failed without saving a step, this one included, for a call on
// attempt whose run last saved a step on attempt lastSaved (0 for never). Only an empty call raises the attempt, so
// the attempts since the last one that saved are the empty calls before this one.
func EmptyCalls(attempt, lastSaved int) int {
	return attempt - max(lastSaved, 1) + 1
}
