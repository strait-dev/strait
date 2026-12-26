package domain

import (
	"database/sql/driver"
	"slices"
)

// FailureReason says why a run ended failed or dead_letter, or why a step
// failed. The zero value means no reason and is stored as NULL.
//
//nolint:recvcheck // Scan and Unmarshal need pointer receivers; the rest take values.
type FailureReason string

// The failure reasons.
const (
	FailureReasonNone         FailureReason = ""
	FailureReasonJobError     FailureReason = "job_error"
	FailureReasonSystemError  FailureReason = "system_error"
	FailureReasonCrash        FailureReason = "crash"
	FailureReasonNonRetryable FailureReason = "non_retryable"
	FailureReasonUnreachable  FailureReason = "unreachable"
	FailureReasonCodeChanged  FailureReason = "code_changed"
)

const failureReasonSubject = "failure_reason"

var failureReasons = []FailureReason{
	FailureReasonJobError, FailureReasonSystemError, FailureReasonCrash,
	FailureReasonNonRetryable, FailureReasonUnreachable, FailureReasonCodeChanged,
}

// FailureReasons returns every failure reason.
func FailureReasons() []FailureReason { return slices.Clone(failureReasons) }

// ParseFailureReason reads a failure reason. The empty string is rejected; a
// caller with no reason uses FailureReasonNone.
func ParseFailureReason(raw string) (FailureReason, error) {
	reason := FailureReason(raw)
	if !reason.Valid() {
		return FailureReasonNone, &UnknownValueError{Subject: failureReasonSubject}
	}
	return reason, nil
}

// Valid reports whether r is one of the failure reasons.
func (r FailureReason) Valid() bool { return slices.Contains(failureReasons, r) }

// NeverRetry reports whether a retry cannot help, whatever the retry policy
// says. For every other reason the policy decides.
func (r FailureReason) NeverRetry() bool {
	return r == FailureReasonNonRetryable || r == FailureReasonCodeChanged
}

// CheckRunFailureReason requires a reason on a failed or dead_letter run and
// forbids one on every other state. code_changed needs a person, so it goes
// with dead_letter only.
func CheckRunFailureReason(state RunStateName, reason FailureReason) error {
	if !state.Valid() {
		return &UnknownValueError{Subject: runStateSubject}
	}
	carries := state == RunStateFailed || state == RunStateDeadLetter
	if err := checkFailureReason("run", string(state), carries, reason); err != nil {
		return err
	}
	if state == RunStateFailed && reason == FailureReasonCodeChanged {
		return &InvalidFailureReasonError{
			Subject: "run", State: string(state), Reason: reason, Problem: FailureReasonNotAllowed,
		}
	}
	return nil
}

// CheckStepFailureReason requires a reason on a failed step and forbids one on
// every other step state.
func CheckStepFailureReason(state StepState, reason FailureReason) error {
	if !state.Valid() {
		return &UnknownValueError{Subject: stepStateSubject}
	}
	return checkFailureReason("step", string(state), state == StepStateFailed, reason)
}

func checkFailureReason(subject, state string, carries bool, reason FailureReason) error {
	if reason != FailureReasonNone && !reason.Valid() {
		return &UnknownValueError{Subject: failureReasonSubject}
	}
	switch {
	case carries && reason == FailureReasonNone:
		return &InvalidFailureReasonError{Subject: subject, State: state, Problem: FailureReasonRequired}
	case !carries && reason != FailureReasonNone:
		return &InvalidFailureReasonError{
			Subject: subject, State: state, Reason: reason, Problem: FailureReasonForbidden,
		}
	default:
		return nil
	}
}

// Value implements driver.Valuer.
func (r FailureReason) Value() (driver.Value, error) {
	if r == FailureReasonNone {
		return nil, nil //nolint:nilnil // A nil value is SQL NULL.
	}
	if !r.Valid() {
		return nil, &UnknownValueError{Subject: failureReasonSubject}
	}
	return string(r), nil
}

// Scan implements sql.Scanner.
func (r *FailureReason) Scan(src any) error {
	if src == nil {
		*r = FailureReasonNone
		return nil
	}
	raw, ok := scanText(src)
	if !ok {
		return &UnknownValueError{Subject: failureReasonSubject}
	}
	reason, err := ParseFailureReason(raw)
	if err != nil {
		return err
	}
	*r = reason
	return nil
}
