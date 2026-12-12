package domain

import "slices"

// ActionState is where one proposed tool call is in its life.
type ActionState string

// The action states. proposed is the only one an action starts in.
const (
	ActionStateProposed ActionState = "proposed"
	ActionStateHeld     ActionState = "held"
	ActionStateApproved ActionState = "approved"
	ActionStateRejected ActionState = "rejected"
	ActionStateBlocked  ActionState = "blocked"
	ActionStateRunning  ActionState = "running"
	ActionStateDone     ActionState = "done"
	ActionStateFailed   ActionState = "failed"
)

// ActionMode says whether an action may really run. A draft action is shown as
// what would have happened: it is held and never runs.
type ActionMode string

// The action modes.
const (
	ActionModeLive  ActionMode = "live"
	ActionModeDraft ActionMode = "draft"
)

const (
	actionStateSubject = "action_state"
	actionModeSubject  = "action_mode"
)

// actionMoves is the move table of a live action. A state with no entry is
// final, and its record is never rewritten.
var actionMoves = map[ActionState][]ActionState{
	ActionStateProposed: {ActionStateHeld, ActionStateRunning, ActionStateBlocked},
	ActionStateHeld:     {ActionStateApproved, ActionStateRejected, ActionStateBlocked},
	// An approved action can still be stopped before it runs, or fail because
	// its callback target cannot be reached.
	ActionStateApproved: {ActionStateRunning, ActionStateBlocked, ActionStateFailed},
	ActionStateRunning:  {ActionStateDone, ActionStateFailed},
}

// draftActionMoves has no path to approved, running, or done, so no sequence of
// moves can run a draft action.
var draftActionMoves = map[ActionState][]ActionState{
	ActionStateProposed: {ActionStateHeld, ActionStateBlocked},
	ActionStateHeld:     {ActionStateRejected},
}

var actionStates = []ActionState{
	ActionStateProposed, ActionStateHeld, ActionStateApproved, ActionStateRejected,
	ActionStateBlocked, ActionStateRunning, ActionStateDone, ActionStateFailed,
}

// ActionStates returns every action state.
func ActionStates() []ActionState { return slices.Clone(actionStates) }

// ParseActionState reads an action state.
func ParseActionState(raw string) (ActionState, error) {
	state := ActionState(raw)
	if !state.Valid() {
		return "", &UnknownValueError{Subject: actionStateSubject}
	}
	return state, nil
}

// ParseActionMode reads an action mode.
func ParseActionMode(raw string) (ActionMode, error) {
	mode := ActionMode(raw)
	if !mode.Valid() {
		return "", &UnknownValueError{Subject: actionModeSubject}
	}
	return mode, nil
}

// Valid reports whether s is one of the action states.
func (s ActionState) Valid() bool { return slices.Contains(actionStates, s) }

// IsFinal reports whether an action in this state never moves again.
func (s ActionState) IsFinal() bool { return s.Valid() && len(actionMoves[s]) == 0 }

// Valid reports whether m is one of the action modes.
func (m ActionMode) Valid() bool { return m == ActionModeLive || m == ActionModeDraft }

// TransitionAction checks a move of an action in the given mode and returns the
// new state.
func TransitionAction(mode ActionMode, from, to ActionState) (ActionState, error) {
	if !mode.Valid() {
		return "", &UnknownValueError{Subject: actionModeSubject}
	}
	if !from.Valid() || !to.Valid() {
		return "", &UnknownValueError{Subject: actionStateSubject}
	}
	moves := actionMoves
	if mode == ActionModeDraft {
		moves = draftActionMoves
	}
	if !slices.Contains(moves[from], to) {
		return "", &InvalidTransitionError{Subject: "action", From: string(from), To: string(to)}
	}
	return to, nil
}

// CheckActionRunState enforces that a run is waiting while any of its live
// actions is held. A held draft action does not hold its run.
func CheckActionRunState(mode ActionMode, action ActionState, run RunStateName) error {
	switch {
	case !mode.Valid():
		return &UnknownValueError{Subject: actionModeSubject}
	case !action.Valid():
		return &UnknownValueError{Subject: actionStateSubject}
	case !run.Valid():
		return &UnknownValueError{Subject: runStateSubject}
	case mode == ActionModeLive && action == ActionStateHeld && run != RunStateWaiting:
		return &HeldActionRunStateError{RunState: run}
	default:
		return nil
	}
}
