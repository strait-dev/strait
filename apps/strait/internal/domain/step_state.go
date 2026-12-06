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

// stepMoves is the complete move table. A state with no entry is final. A
// waiting step may finish without running again: a sleep ends, an event
// arrives, or its wait times out.
var stepMoves = map[StepState][]StepState{
	StepStateRunning: {StepStateWaiting, StepStateCompleted, StepStateFailed},
	StepStateWaiting: {StepStateRunning, StepStateCompleted, StepStateFailed},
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
