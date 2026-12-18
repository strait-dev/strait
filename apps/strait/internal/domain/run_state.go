package domain

import (
	"database/sql/driver"
	"slices"
)

// RunStateName is where a run is in its life. Every run kind uses these states.
//
//nolint:recvcheck // Scan and Unmarshal need pointer receivers; the rest take values.
type RunStateName string

// The run states.
const (
	RunStateScheduled  RunStateName = "scheduled"
	RunStateQueued     RunStateName = "queued"
	RunStateRunning    RunStateName = "running"
	RunStateWaiting    RunStateName = "waiting"
	RunStatePaused     RunStateName = "paused"
	RunStateCompleted  RunStateName = "completed"
	RunStateFailed     RunStateName = "failed"
	RunStateTimedOut   RunStateName = "timed_out"
	RunStateExpired    RunStateName = "expired"
	RunStateCanceled   RunStateName = "canceled"
	RunStateDeadLetter RunStateName = "dead_letter"
)

const runStateSubject = "run_state"

// runMoves is the complete move table. A state with no entry is final.
var runMoves = map[RunStateName][]RunStateName{
	RunStateScheduled: {RunStateQueued, RunStateCanceled, RunStateExpired},
	// The run timeout covers the whole run, so it also ends one that waits for a
	// retry in queued or that is paused.
	// A pause of a pipeline run also holds the runs of its steps that have not started.
	RunStateQueued: {RunStateRunning, RunStateCanceled, RunStateExpired, RunStateTimedOut, RunStatePaused},
	RunStateRunning: {
		RunStateWaiting, RunStatePaused, RunStateCompleted, RunStateFailed,
		RunStateTimedOut, RunStateCanceled, RunStateDeadLetter,
		// A retry after backoff.
		RunStateQueued,
	},
	// waiting to queued is the snooze wake, which has to pass the concurrency
	// limiter again before it runs.
	RunStateWaiting: {RunStateRunning, RunStateQueued, RunStateTimedOut, RunStateCanceled},
	RunStatePaused:  {RunStateQueued, RunStateCanceled, RunStateTimedOut},
}

var runStates = []RunStateName{
	RunStateScheduled, RunStateQueued, RunStateRunning, RunStateWaiting, RunStatePaused,
	RunStateCompleted, RunStateFailed, RunStateTimedOut, RunStateExpired, RunStateCanceled,
	RunStateDeadLetter,
}

// RunStates returns every run state.
func RunStates() []RunStateName { return slices.Clone(runStates) }

// FinalRunStates returns every state a run never leaves.
func FinalRunStates() []RunStateName {
	return slices.DeleteFunc(RunStates(), func(s RunStateName) bool { return !s.IsFinal() })
}

// ParseRunState reads a run state. The empty string is not a state.
func ParseRunState(raw string) (RunStateName, error) {
	state := RunStateName(raw)
	if !state.Valid() {
		return "", &UnknownValueError{Subject: runStateSubject}
	}
	return state, nil
}

// Valid reports whether s is one of the run states.
func (s RunStateName) Valid() bool { return slices.Contains(runStates, s) }

// IsFinal reports whether a run in this state never moves again.
func (s RunStateName) IsFinal() bool { return s.Valid() && len(runMoves[s]) == 0 }

// IsTerminal is IsFinal, under the name the pipeline statuses use.
func (s RunStateName) IsTerminal() bool { return s.IsFinal() }

// HoldsConcurrencySlot reports whether a run in this state counts against
// concurrency limits. A waiting or paused run has given its slot back.
func (s RunStateName) HoldsConcurrencySlot() bool { return s == RunStateRunning }

// IsFailure reports whether the run ended without doing its work. An expired
// run never started, so it is not a failure.
func (s RunStateName) IsFailure() bool {
	switch s {
	case RunStateFailed, RunStateTimedOut, RunStateDeadLetter:
		return true
	default:
		return false
	}
}

// IsDeadLetter reports whether the run is kept aside for a person.
func (s RunStateName) IsDeadLetter() bool { return s == RunStateDeadLetter }

// NextRunStates returns the states a run may move to from s.
func NextRunStates(s RunStateName) []RunStateName { return slices.Clone(runMoves[s]) }

// CheckRunMove reports whether the move table allows from to to. A repeat of
// the current state is not a move.
func CheckRunMove(from, to RunStateName) error {
	if !from.Valid() || !to.Valid() {
		return &UnknownValueError{Subject: runStateSubject}
	}
	if !slices.Contains(runMoves[from], to) {
		return &InvalidTransitionError{Subject: "run", From: string(from), To: string(to)}
	}
	return nil
}

// TransitionRun checks a move together with the failure reason it records, and
// returns the new state. It checks that both states are known, then the move,
// then the reason.
func TransitionRun(from, to RunStateName, reason FailureReason) (RunStateName, error) {
	if err := CheckRunMove(from, to); err != nil {
		return "", err
	}
	if err := CheckRunFailureReason(to, reason); err != nil {
		return "", err
	}
	return to, nil
}

// Value implements driver.Valuer, so an unknown state never reaches SQL.
func (s RunStateName) Value() (driver.Value, error) {
	if !s.Valid() {
		return nil, &UnknownValueError{Subject: runStateSubject}
	}
	return string(s), nil
}

// Scan implements sql.Scanner.
func (s *RunStateName) Scan(src any) error {
	raw, ok := scanText(src)
	if !ok {
		return &UnknownValueError{Subject: runStateSubject}
	}
	state, err := ParseRunState(raw)
	if err != nil {
		return err
	}
	*s = state
	return nil
}

// MarshalText implements encoding.TextMarshaler.
func (s RunStateName) MarshalText() ([]byte, error) {
	if !s.Valid() {
		return nil, &UnknownValueError{Subject: runStateSubject}
	}
	return []byte(s), nil
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (s *RunStateName) UnmarshalText(text []byte) error {
	state, err := ParseRunState(string(text))
	if err != nil {
		return err
	}
	*s = state
	return nil
}

func scanText(src any) (string, bool) {
	switch value := src.(type) {
	case string:
		return value, true
	case []byte:
		return string(value), true
	default:
		return "", false
	}
}

// RunClaimHeld reports whether claim still speaks for a run in state whose claim
// generation is current. A holder that put its own run into waiting or paused
// released the claim by doing so, which raised the generation by one, and stays
// the last holder until the run is queued again.
func RunClaimHeld(state RunStateName, current, claim int64) bool {
	if claim <= 0 {
		return false
	}
	if state == RunStateWaiting || state == RunStatePaused {
		claim++
	}
	return current == claim
}
