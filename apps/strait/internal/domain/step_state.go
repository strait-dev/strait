package domain

import "slices"

// StepState is where a workflow step is in its life. A step that never ran has
// no state, because it has no journal row.
type StepState string

// The step states.
const (
	StepStateRunning   StepState = "running"
	StepStateWaiting   StepState = "waiting"
	StepStateCompleted StepState = "completed"
	StepStateFailed    StepState = "failed"
)

const stepStateSubject = "step_state"

// stepMoves is the complete move table of design.md section 2. A state with
// no entry is final. A running step is one whose try failed with tries left:
// its next try ends it completed or failed, or leaves it running. A waiting
// step ends when its wait does: a sleep ends, an event arrives, or the wait
// times out. A running step never waits and a wait never runs: the save of
// steps (store.workflowSaveSQL) and the end of a wait keep to this table.
var stepMoves = map[StepState][]StepState{
	StepStateRunning: {StepStateCompleted, StepStateFailed},
	StepStateWaiting: {StepStateCompleted, StepStateFailed},
}

var stepStates = []StepState{StepStateRunning, StepStateWaiting, StepStateCompleted, StepStateFailed}

// StepStates returns every step state.
func StepStates() []StepState { return slices.Clone(stepStates) }

// ParseStepState reads a step state.
func ParseStepState(raw string) (StepState, error) {
	state := StepState(raw)
	if !state.Valid() {
		return "", &UnknownValueError{Subject: stepStateSubject}
	}
	return state, nil
}

// Valid reports whether s is one of the step states.
func (s StepState) Valid() bool { return slices.Contains(stepStates, s) }

// IsFinal reports whether a step in this state never moves again.
func (s StepState) IsFinal() bool { return s.Valid() && len(stepMoves[s]) == 0 }

// TransitionStep checks a step move together with the failure reason it
// records, and returns the new state.
func TransitionStep(from, to StepState, reason FailureReason) (StepState, error) {
	if !from.Valid() || !to.Valid() {
		return "", &UnknownValueError{Subject: stepStateSubject}
	}
	if !slices.Contains(stepMoves[from], to) {
		return "", &InvalidTransitionError{Subject: "step", From: string(from), To: string(to)}
	}
	if err := CheckStepFailureReason(to, reason); err != nil {
		return "", err
	}
	return to, nil
}
