package pipetrace

import (
	"errors"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tracelog"
)

// log is the moves of one run, as the triggers write them.
type log struct {
	moves []move
}

func (l *log) create(tx, steps string) *log {
	return l.add(move{tx: tx, state: ptr("running"), undo: ptr("none"), steps: []byte(steps)})
}

func (l *log) step(tx, ref, state string) *log {
	return l.add(move{tx: tx, step: ptr(ref), state: ptr(state)})
}

func (l *log) run(tx, state, undo string) *log {
	return l.add(move{tx: tx, state: ptr(state), undo: ptr(undo)})
}

func (l *log) add(m move) *log {
	m.seq = int64(len(l.moves) + 1)
	l.moves = append(l.moves, m)
	return l
}

func ptr(s string) *string { return &s }

// twoJobs is a pipeline of two job steps, b after a.
const twoJobs = `[{"step_ref":"a","step_type":"job"},{"step_ref":"b","step_type":"job","depends_on":["a"],"on_failure":"continue"}]`

func TestLinesFollowTheTransactions(t *testing.T) {
	t.Parallel()

	t.Run("SPECS-031 the insert of a run and its steps restates the first state of the model", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", twoJobs).step("1", "a", "pending").step("1", "b", "pending")
		sh, err := shapeOf(l.moves)
		require.NoError(t, err)
		first, rest, pauses := lines(sh, l.moves)
		assert.Equal(t, map[string]string{"a": "pending", "b": "pending"}, first.sr)
		assert.Empty(t, rest, "nothing changed")
		assert.Zero(t, pauses)
	})

	t.Run("SPECS-031 a transaction that only starts or ends steps is a line for each write", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", twoJobs).step("1", "a", "pending").step("1", "b", "pending").
			step("2", "a", "running").step("2", "b", "running")
		sh, err := shapeOf(l.moves)
		require.NoError(t, err)
		_, rest, _ := lines(sh, l.moves)
		require.Len(t, rest, 2)
		assert.Equal(t, map[string]string{"a": "running", "b": "pending"}, rest[0].sr)
		assert.Equal(t, map[string]string{"a": "running", "b": "running"}, rest[1].sr)
	})

	t.Run("SPECS-031 a transaction that moves the run is one line, and a cancel of its steps is part of that move", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", twoJobs).step("1", "a", "running").
			run("2", "paused", "none").run("3", "canceled", "none").step("3", "a", "canceled").step("3", "b", "canceled")
		sh, err := shapeOf(l.moves)
		require.NoError(t, err)
		_, rest, pauses := lines(sh, l.moves)
		require.Len(t, rest, 3)
		assert.Equal(t, "canceled", rest[2].run)
		assert.Equal(t, 1, rest[2].moves, "one Cancel of the model")
		assert.Equal(t, 1, pauses)
	})

	t.Run("SPECS-031 the model takes the dependencies, kinds and policies of the version", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", `[{"step_ref":"w","step_type":"approval"},{"step_ref":"j","depends_on":["w","gone"]}]`).
			step("1", "w", "pending").step("1", "j", "pending")
		sh, err := shapeOf(l.moves)
		require.NoError(t, err)
		module := sh.module()
		assert.Contains(t, module, `StepsShape == {"j", "w"}`)
		assert.Contains(t, module, `s = "w" -> "wait"`)
		assert.Contains(t, module, `s = "j" -> {"w"}`, "a dependency without a step run is left out")
		assert.Contains(t, module, `s = "j" -> "fail_pipeline"`)
	})
}

// TestPipelineRecordingsAreChecked holds the recorder to the model: a run the model allows conforms, and a
// run that breaks a promise of specs/pipelinerun is refused.
func TestPipelineRecordingsAreChecked(t *testing.T) {
	t.Parallel()
	check := func(t *testing.T, l *log) error {
		t.Helper()
		trace, m, about, err := checkRun(t.TempDir(), l.moves)
		require.NoError(t, err)
		t.Log(about)
		err = tracelog.Check(t.Context(), t.TempDir(), trace, m)
		if errors.Is(err, tracelog.ErrNoChecker) {
			if os.Getenv("CI") != "" {
				t.Fatal(err)
			}
			t.Skip(err)
		}
		return err
	}
	started := func() *log {
		return (&log{}).create("1", twoJobs).step("1", "a", "pending").step("1", "b", "pending").step("1", "a", "running")
	}

	t.Run("SPECS-031 a run that completes its steps in order conforms", func(t *testing.T) {
		t.Parallel()
		l := started().step("2", "a", "completed").step("2", "b", "running").
			step("3", "b", "completed").run("3", "completed", "none")
		assert.NoError(t, check(t, l))
	})

	t.Run("SPECS-031 a run that fails and then runs again is refused", func(t *testing.T) {
		t.Parallel()
		l := started().step("2", "a", "failed").run("2", "failed", "none").step("2", "b", "canceled").
			run("3", "running", "none")
		assert.ErrorIs(t, check(t, l), tracelog.ErrNotAllowed)
	})

	t.Run("SPECS-031 a step that starts before its dependency ended is refused", func(t *testing.T) {
		t.Parallel()
		l := started().step("2", "b", "running")
		assert.ErrorIs(t, check(t, l), tracelog.ErrNotAllowed)
	})

	t.Run("SPECS-031 an undo of a run that completed is refused", func(t *testing.T) {
		t.Parallel()
		l := started().step("2", "a", "completed").step("2", "b", "running").
			step("3", "b", "completed").run("3", "completed", "none").run("4", "completed", "running")
		assert.ErrorIs(t, check(t, l), tracelog.ErrNotAllowed)
	})
}

// TestStoreRecordingsAreCheckedAgainstTheTables holds WatchMoves: the setup of a test starts a new check, and a
// move of the code outside the tables of specs/common is refused.
func TestStoreRecordingsAreCheckedAgainstTheTables(t *testing.T) {
	t.Parallel()
	check := func(t *testing.T, l *log) []error {
		t.Helper()
		sh, err := shapeOf(l.moves)
		require.NoError(t, err)
		var errs []error
		for _, seg := range segments(sh, l.moves) {
			if len(seg.lines) == 0 {
				continue
			}
			trace, m, about, err := checkMoves(t.TempDir(), sh, seg)
			require.NoError(t, err)
			t.Log(about)
			err = tracelog.Check(t.Context(), t.TempDir(), trace, m)
			if errors.Is(err, tracelog.ErrNoChecker) {
				if os.Getenv("CI") != "" {
					t.Fatal(err)
				}
				t.Skip(err)
			}
			errs = append(errs, err)
		}
		return errs
	}
	fixture := func(l *log, tx, state string) *log {
		return l.add(move{tx: tx, state: ptr(state), undo: ptr("none"), fixture: true})
	}

	t.Run("SPECS-032 a run a test made failed starts there, and the moves of the code after a setup are checked from it", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).add(move{tx: "1", state: ptr("failed"), undo: ptr("none"), steps: []byte(`[]`), inserted: true}).
			run("2", "failed", "running").run("3", "failed", "done")
		fixture(l, "4", "running")
		l.run("5", "completed", "none")
		errs := check(t, l)
		require.Len(t, errs, 2)
		assert.NoError(t, errs[0])
		assert.NoError(t, errs[1])
	})

	t.Run("SPECS-032 a step the code takes from waiting back to pending is refused", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", twoJobs).add(move{tx: "2", step: ptr("a"), state: ptr("waiting"), inserted: true}).
			step("3", "a", "pending")
		errs := check(t, l)
		require.Len(t, errs, 1)
		assert.ErrorIs(t, errs[0], tracelog.ErrNotAllowed)
	})

	t.Run("SPECS-032 a final run the code moves again is refused", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", "[]").run("2", "failed", "none").run("3", "canceled", "none")
		errs := check(t, l)
		require.Len(t, errs, 1)
		assert.ErrorIs(t, errs[0], tracelog.ErrNotAllowed)
	})
}
