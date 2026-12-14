package domain

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRunMovesOfEachKind(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-014 a job and an external run keep the job table", func(t *testing.T) {
		t.Parallel()
		for _, kind := range []RunKind{RunKindJob, RunKindExternal} {
			for _, from := range RunStates() {
				assert.Equal(t, NextRunStates(from), NextRunStatesOf(kind, from), "%s from %s", kind, from)
				for _, to := range RunStates() {
					assert.Equal(t, CheckRunMove(from, to) == nil, CheckRunMoveOf(kind, from, to) == nil,
						"%s %s to %s", kind, from, to)
				}
			}
		}
	})

	t.Run("RUNS-014 a code-first run adds the three moves of a pause", func(t *testing.T) {
		t.Parallel()
		added := []runStateMove{
			{from: RunStateQueued, to: RunStatePaused},
			{from: RunStateWaiting, to: RunStatePaused},
			{from: RunStatePaused, to: RunStateWaiting},
		}
		for _, kind := range []RunKind{RunKindWorkflow, RunKindAgent} {
			for _, from := range RunStates() {
				for _, to := range RunStates() {
					want := CheckRunMove(from, to) == nil || slices.Contains(added, runStateMove{from: from, to: to})
					assert.Equal(t, want, CheckRunMoveOf(kind, from, to) == nil, "%s %s to %s", kind, from, to)
				}
			}
		}
		for _, move := range added {
			require.Error(t, CheckRunMove(move.from, move.to), "a job never makes this move")
		}
	})

	t.Run("PIPE-196 a pipeline run moves between running, paused and four ends", func(t *testing.T) {
		t.Parallel()
		ends := []RunStateName{RunStateCompleted, RunStateFailed, RunStateTimedOut, RunStateCanceled}
		accepted := 0
		for _, from := range RunStates() {
			for _, to := range RunStates() {
				open := from == RunStateRunning || from == RunStatePaused
				want := open && from != to && (to == RunStateRunning || to == RunStatePaused || slices.Contains(ends, to))
				assert.Equal(t, want, CheckRunMoveOf(RunKindPipeline, from, to) == nil, "%s to %s", from, to)
				if want {
					accepted++
				}
			}
		}
		assert.Equal(t, 10, accepted)
	})

	t.Run("RUNS-081 no kind leaves a final state", func(t *testing.T) {
		t.Parallel()
		for _, kind := range RunKinds() {
			for _, state := range RunStatesOf(kind) {
				assert.Equal(t, state.IsFinal(), len(NextRunStatesOf(kind, state)) == 0, "%s in %s", kind, state)
			}
		}
	})

	t.Run("DOM-057 an unknown kind or state is a typed error", func(t *testing.T) {
		t.Parallel()
		requireUnknownValue(t, CheckRunMoveOf("cron", RunStateQueued, RunStateRunning), "run_kind")
		requireUnknownValue(t, CheckRunMoveOf(RunKindPipeline, "compensating", RunStateFailed), "run_state")
		assert.Empty(t, RunStatesOf("cron"))
		assert.Empty(t, NextRunStatesOf("cron", RunStateQueued))
	})

	t.Run("DOM-097 a failed pipeline run needs a reason", func(t *testing.T) {
		t.Parallel()
		_, err := TransitionRunOf(RunKindPipeline, RunStateRunning, RunStateFailed, FailureReasonNone)
		var missing *InvalidFailureReasonError
		require.ErrorAs(t, err, &missing)
		got, err := TransitionRunOf(RunKindPipeline, RunStatePaused, RunStateFailed, FailureReasonJobError)
		require.NoError(t, err)
		assert.Equal(t, RunStateFailed, got)
	})
}

// A caller must not be able to change a move table through what it is given.
func TestNextRunStatesOfIsACopy(t *testing.T) {
	t.Parallel()
	for _, kind := range RunKinds() {
		NextRunStatesOf(kind, RunStateRunning)[0] = RunStateScheduled
		assert.NotContains(t, NextRunStatesOf(kind, RunStateRunning), RunStateScheduled, kind)
	}
	assert.Len(t, NextRunStates(RunStatePaused), 3, "joining the code-first table left the job table alone")
}

func TestRunIndexState_KeepsPipelinesApart(t *testing.T) {
	t.Parallel()
	called := map[string]bool{}
	for _, kind := range RunKinds() {
		if kind == RunKindPipeline {
			continue
		}
		assert.Equal(t, "active", RunIndexState(kind, RunStateQueued))
		assert.Equal(t, "active", RunIndexState(kind, RunStateRunning))
		assert.Equal(t, "waiting", RunIndexState(kind, RunStateWaiting))
		for _, state := range RunStates() {
			called[RunIndexState(kind, state)] = true
		}
	}
	for _, state := range RunStates() {
		assert.False(t, called[RunIndexState(RunKindPipeline, state)], "a pipeline run shares an index_state in %s", state)
	}
	assert.Equal(t, "pipeline_running", RunIndexState(RunKindPipeline, RunStateRunning))
}

func TestUndoMoves(t *testing.T) {
	t.Parallel()
	allowed := map[[2]UndoState]bool{
		{UndoNone, UndoRunning}:   true,
		{UndoNone, UndoFailed}:    true,
		{UndoRunning, UndoDone}:   true,
		{UndoRunning, UndoFailed}: true,
	}
	for _, from := range append(UndoStates(), UndoNone) {
		for _, to := range UndoStates() {
			assert.Equal(t, allowed[[2]UndoState{from, to}], CheckUndoMove(from, to) == nil, "%q to %q", from, to)
		}
	}
	requireUnknownValue(t, CheckUndoMove(UndoRunning, UndoNone), "undo_state")
	requireUnknownValue(t, CheckUndoMove("compensating", UndoDone), "undo_state")
	assert.True(t, UndoRunning.IsOpen())
	for _, state := range []UndoState{UndoNone, UndoDone, UndoFailed} {
		assert.False(t, state.IsOpen(), state)
	}
}

func TestCheckRunUndo_OnlyAnEndedPipelineRun(t *testing.T) {
	t.Parallel()
	for _, kind := range RunKinds() {
		for _, state := range RunStates() {
			require.NoError(t, CheckRunUndo(kind, state, UndoNone))
			want := kind == RunKindPipeline &&
				(state == RunStateFailed || state == RunStateTimedOut || state == RunStateCanceled)
			for _, undo := range UndoStates() {
				assert.Equal(t, want, CheckRunUndo(kind, state, undo) == nil, "%s %s %s", kind, state, undo)
			}
		}
	}
	requireUnknownValue(t, CheckRunUndo("cron", RunStateFailed, UndoDone), "run_kind")
	requireUnknownValue(t, CheckRunUndo(RunKindPipeline, "compensating", UndoDone), "run_state")
	requireUnknownValue(t, CheckRunUndo(RunKindPipeline, RunStateFailed, "compensated"), "undo_state")
}

func TestUndoStateInTheDatabase(t *testing.T) {
	t.Parallel()
	for _, state := range append(UndoStates(), UndoNone) {
		value, err := state.Value()
		require.NoError(t, err)
		scanned := UndoRunning
		require.NoError(t, scanned.Scan(value))
		assert.Equal(t, state, scanned)
	}
	none, err := UndoNone.Value()
	require.NoError(t, err)
	assert.Nil(t, none)
	_, err = UndoState("compensated").Value()
	requireUnknownValue(t, err, "undo_state")
	var scanned UndoState
	requireUnknownValue(t, scanned.Scan(""), "undo_state")
	requireUnknownValue(t, scanned.Scan(7), "undo_state")
}

// The API shows the status of a pipeline run, which is the state of its row in runs.
func TestPipelineStatusWords(t *testing.T) {
	t.Parallel()

	t.Run("PIPE-191 each status of a pipeline run is its state in runs, with the same moves", func(t *testing.T) {
		t.Parallel()
		states := RunStatesOf(RunKindPipeline)
		assert.Len(t, validPipelineTransitions, len(states))
		for _, from := range states {
			status := PipelineRunStatus(from)
			require.True(t, status.IsValid(), from)
			moves := make([]PipelineRunStatus, 0, len(states))
			for _, to := range NextRunStatesOf(RunKindPipeline, from) {
				moves = append(moves, PipelineRunStatus(to))
			}
			assert.ElementsMatch(t, moves, validPipelineTransitions[status], from)
			assert.Equal(t, status.Undoable(), CheckRunUndo(RunKindPipeline, from, UndoRunning) == nil, from)
		}
	})
}
