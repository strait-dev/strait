package domain

import (
	"database/sql/driver"
	"slices"
)

// UndoState is where the undo of a pipeline run is (runs.undo_state). It is beside the state of the
// run, which is final and stays as it is. The zero value means there is no undo and is stored as
// NULL.
//
//nolint:recvcheck // Scan needs a pointer receiver; the rest take values.
type UndoState string

// The undo states. An undo that waits for the last steps of its run to end is running.
const (
	UndoNone    UndoState = ""
	UndoRunning UndoState = "running"
	UndoDone    UndoState = "done"
	// UndoFailed is an undo that ended with a step that could not be undone. The other steps were.
	UndoFailed UndoState = "failed"
)

const undoStateSubject = "undo_state"

var undoStates = []UndoState{UndoRunning, UndoDone, UndoFailed}

// undoMoves is the complete move table. An undo that cannot start goes from none to failed.
var undoMoves = map[UndoState][]UndoState{
	UndoNone:    {UndoRunning, UndoFailed},
	UndoRunning: {UndoDone, UndoFailed},
}

// undoneRunStates are the states of a run that can have an undo: every end but completed.
var undoneRunStates = []RunStateName{RunStateFailed, RunStateTimedOut, RunStateCanceled}

// UndoStates returns every stored undo state.
func UndoStates() []UndoState { return slices.Clone(undoStates) }

// ParseUndoState reads an undo state. The empty string is rejected; a run with no undo uses
// UndoNone.
func ParseUndoState(raw string) (UndoState, error) {
	state := UndoState(raw)
	if !state.Valid() {
		return UndoNone, &UnknownValueError{Subject: undoStateSubject}
	}
	return state, nil
}

// Valid reports whether s is one of the stored undo states.
func (s UndoState) Valid() bool { return slices.Contains(undoStates, s) }

// IsOpen reports whether the undo still has work to do. Such a run counts as open for retention,
// for the delete of its project and for the sweep of trigger keys, although its state is final.
func (s UndoState) IsOpen() bool { return s == UndoRunning }

// Ended reports whether the undo is over. A run without an undo has none to wait for.
func (s UndoState) Ended() bool { return s == UndoDone || s == UndoFailed }

// CheckUndoMove reports whether an undo may go from one state to another.
func CheckUndoMove(from, to UndoState) error {
	if (from != UndoNone && !from.Valid()) || !to.Valid() {
		return &UnknownValueError{Subject: undoStateSubject}
	}
	if !slices.Contains(undoMoves[from], to) {
		return &InvalidTransitionError{Subject: "undo", From: string(from), To: string(to)}
	}
	return nil
}

// CheckRunUndo reports whether a run of kind in state may carry undo: only a pipeline run that
// ended without completing has one. The database checks the same (runs_pipeline_check).
func CheckRunUndo(kind RunKind, state RunStateName, undo UndoState) error {
	switch {
	case !kind.Valid():
		return &UnknownValueError{Subject: runKindSubject}
	case !state.Valid():
		return &UnknownValueError{Subject: runStateSubject}
	case undo == UndoNone:
		return nil
	case !undo.Valid():
		return &UnknownValueError{Subject: undoStateSubject}
	case kind != RunKindPipeline || !slices.Contains(undoneRunStates, state):
		return &InvalidTransitionError{Subject: "undo", From: string(state), To: string(undo)}
	default:
		return nil
	}
}

// Value implements driver.Valuer.
func (s UndoState) Value() (driver.Value, error) {
	if s == UndoNone {
		return nil, nil //nolint:nilnil // A nil value is SQL NULL.
	}
	if !s.Valid() {
		return nil, &UnknownValueError{Subject: undoStateSubject}
	}
	return string(s), nil
}

// Scan implements sql.Scanner.
func (s *UndoState) Scan(src any) error {
	if src == nil {
		*s = UndoNone
		return nil
	}
	raw, ok := scanText(src)
	if !ok {
		return &UnknownValueError{Subject: undoStateSubject}
	}
	state, err := ParseUndoState(raw)
	if err != nil {
		return err
	}
	*s = state
	return nil
}
