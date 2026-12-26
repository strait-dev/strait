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
	return l.add(move{tx: tx, state: new("running"), undo: new("none"), steps: []byte(steps), inserted: true})
}

// insert is the insert of a step run in the status it is stored in.
func (l *log) insert(tx, ref, state string) *log {
	return l.add(move{tx: tx, step: new(ref), state: new(state), inserted: true})
}

func (l *log) step(tx, ref, state string) *log {
	return l.add(move{tx: tx, step: new(ref), state: new(state)})
}

func (l *log) run(tx, state, undo string) *log {
	return l.add(move{tx: tx, state: new(state), undo: new(undo)})
}

func (l *log) add(m move) *log {
	m.seq = int64(len(l.moves) + 1)
	l.moves = append(l.moves, m)
	return l
}

// twoJobs is a pipeline of two job steps, b after a.
const twoJobs = `[{"step_ref":"a","step_type":"job"},{"step_ref":"b","step_type":"job","depends_on":["a"],"on_failure":"continue"}]`

// continueThenJob is a pipeline of two job steps, b after a, whose a may fail.
const continueThenJob = `[{"step_ref":"a","step_type":"job","on_failure":"continue"},{"step_ref":"b","step_type":"job","depends_on":["a"]}]`

// twoRoots is a pipeline of two job steps that depend on nothing.
const twoRoots = `[{"step_ref":"a","step_type":"job"},{"step_ref":"b","step_type":"job"}]`

// inserted is a run of twoJobs as the engine stores it: a is ready, b waits for a.
func inserted() *log {
	return (&log{}).create("1", twoJobs).insert("1", "a", "pending").insert("1", "b", "waiting")
}

func TestLinesFollowTheTransactions(t *testing.T) {
	t.Parallel()

	t.Run("SPECS-031 the insert of a run and its steps is the first state of the model", func(t *testing.T) {
		t.Parallel()
		l := inserted()
		sh, err := shapeOf(l.moves)
		require.NoError(t, err)
		first, rest, pauses := lines(sh, l.moves)
		assert.Equal(t, map[string]string{"a": "pending", "b": "waiting"}, first.sr)
		assert.Empty(t, rest, "nothing changed")
		assert.Zero(t, pauses)
	})

	t.Run("SPECS-031 a transaction that only starts or ends steps is a line for each write", func(t *testing.T) {
		t.Parallel()
		l := inserted().step("2", "a", "running").step("2", "b", "running")
		sh, err := shapeOf(l.moves)
		require.NoError(t, err)
		_, rest, _ := lines(sh, l.moves)
		require.Len(t, rest, 2)
		assert.Equal(t, map[string]string{"a": "running", "b": "waiting"}, rest[0].sr)
		assert.Equal(t, map[string]string{"a": "running", "b": "running"}, rest[1].sr)
	})

	t.Run("SPECS-031 a transaction that moves the run is one line, and a cancel of its steps is part of that move", func(t *testing.T) {
		t.Parallel()
		l := inserted().step("1", "a", "running").
			run("2", "paused", "none").run("3", "canceled", "none").step("3", "a", "canceled").step("3", "b", "canceled")
		sh, err := shapeOf(l.moves)
		require.NoError(t, err)
		_, rest, pauses := lines(sh, l.moves)
		require.Len(t, rest, 3)
		assert.Equal(t, "canceled", rest[2].run)
		assert.Equal(t, 1, rest[2].moves, "one Cancel of the model")
		assert.Equal(t, 1, pauses)
	})

	t.Run("SPECS-031 a skip of a condition is a step of the model, a skip of a failure is not", func(t *testing.T) {
		t.Parallel()
		l := inserted().step("2", "a", "skipped").step("2", "b", "running").
			step("3", "a", "failed").step("3", "b", "skipped").step("3", "c", "canceled")
		sh, err := shapeOf(l.moves)
		require.NoError(t, err)
		_, rest, _ := lines(sh, l.moves)
		require.Len(t, rest, 3)
		assert.Equal(t, 1, rest[0].moves, "the condition skips a")
		assert.Equal(t, 1, rest[2].moves, "one FailEnd skips and cancels the rest")
	})

	t.Run("SPECS-031 the model takes the dependencies, kinds and policies of the version", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", `[{"step_ref":"w","step_type":"approval"},{"step_ref":"j","depends_on":["w","gone"]}]`).
			insert("1", "w", "pending").insert("1", "j", "waiting")
		sh, err := shapeOf(l.moves)
		require.NoError(t, err)
		module := sh.module()
		assert.Contains(t, module, `StepsShape == {"j", "w"}`)
		assert.Contains(t, module, `s = "w" -> "wait"`)
		assert.Contains(t, module, `s = "j" -> {"w"}`, "a dependency without a step run is left out")
		assert.Contains(t, module, `s = "j" -> "fail_pipeline"`)
	})
}

func TestFeaturesFollowTheRecording(t *testing.T) {
	t.Parallel()

	t.Run("SPECS-031 a run that only starts and ends its steps needs no hold, skip, operator or repair", func(t *testing.T) {
		t.Parallel()
		l := inserted().step("2", "a", "running").step("3", "a", "failed").step("3", "b", "skipped")
		sh, err := shapeOf(l.moves)
		require.NoError(t, err)
		assert.Equal(t, features{}, featuresOf(sh, l.moves), "a skip where a step fails is part of that failure")
	})

	t.Run("SPECS-031 a hold, a skip of a condition and a completion of a step that never ran are each needed", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", twoRoots).insert("1", "a", "pending").insert("1", "b", "pending").
			step("1", "a", "waiting").step("2", "b", "skipped").step("3", "a", "completed")
		sh, err := shapeOf(l.moves)
		require.NoError(t, err)
		assert.Equal(t, features{holds: true, skips: true, operated: true}, featuresOf(sh, l.moves))
	})

	t.Run("SPECS-031 a step that waits with a start time can be repaired", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", `[{"step_ref":"w","step_type":"approval"}]`).insert("1", "w", "pending")
		sh, err := shapeOf(l.moves)
		require.NoError(t, err)
		assert.True(t, featuresOf(sh, l.moves).repairs)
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
		return inserted().step("1", "a", "running")
	}

	t.Run("SPECS-031 a run that completes its steps in order conforms", func(t *testing.T) {
		t.Parallel()
		l := started().step("2", "a", "completed").step("2", "b", "running").
			step("3", "b", "completed").run("3", "completed", "none")
		assert.NoError(t, check(t, l))
	})

	t.Run("SPECS-031 PIPE-221 a first step its condition skips counts for its dependent, which runs", func(t *testing.T) {
		t.Parallel()
		l := inserted().step("1", "a", "skipped").step("1", "b", "running").
			step("2", "b", "completed").run("2", "completed", "none")
		assert.NoError(t, check(t, l))
	})

	t.Run("SPECS-031 PIPE-076 a first step a limit holds back waits and starts when a slot frees", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", twoRoots).insert("1", "a", "pending").insert("1", "b", "pending").
			step("1", "a", "running").step("1", "b", "waiting").
			step("2", "a", "completed").step("2", "b", "running").
			step("3", "b", "completed").run("3", "completed", "none")
		assert.NoError(t, check(t, l))
	})

	t.Run("SPECS-031 PIPE-234 a retry that takes every step over completes at its start", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", twoJobs).insert("1", "a", "completed").insert("1", "b", "completed").
			run("1", "completed", "none")
		assert.NoError(t, check(t, l))
	})

	t.Run("PIPE-300 a step canceled with its own job run counts under continue", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", continueThenJob).insert("1", "a", "pending").insert("1", "b", "waiting").
			step("1", "a", "running").step("2", "a", "canceled").step("2", "b", "running").
			step("3", "b", "completed").run("3", "completed", "none")
		assert.NoError(t, check(t, l))
	})

	t.Run("PIPE-300 a step canceled with its own job run fails its run", func(t *testing.T) {
		t.Parallel()
		assert.NoError(t, check(t, started().step("2", "a", "canceled").run("2", "failed", "none").step("2", "b", "canceled")))
	})

	t.Run("PIPE-300 a run that completes with a canceled step is refused", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", twoRoots).insert("1", "a", "pending").insert("1", "b", "pending").
			step("1", "a", "running").step("1", "b", "running").
			step("2", "b", "completed").step("3", "a", "canceled").run("3", "completed", "none")
		assert.ErrorIs(t, check(t, l), tracelog.ErrNotAllowed)
	})

	t.Run("PIPE-303 a step that cannot start is held, and fails by its policy", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", twoJobs).insert("1", "a", "pending").insert("1", "b", "waiting").
			step("1", "a", "waiting").step("1", "a", "failed").run("1", "failed", "none").step("1", "b", "canceled")
		require.NoError(t, check(t, l))
		l = started().step("2", "a", "completed").step("2", "b", "failed").run("2", "completed", "none")
		assert.NoError(t, check(t, l))
	})

	t.Run("PIPE-303 a step that fails while its dependency still runs is refused", func(t *testing.T) {
		t.Parallel()
		assert.ErrorIs(t, check(t, started().step("2", "b", "failed").run("2", "failed", "none").step("2", "a", "canceled")),
			tracelog.ErrNotAllowed)
	})

	t.Run("SPECS-031 a step stored ready while its dependency has not ended is refused", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).create("1", twoJobs).insert("1", "a", "pending").insert("1", "b", "pending")
		assert.ErrorIs(t, check(t, l), tracelog.ErrNotAllowed)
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
		return l.add(move{tx: tx, state: new(state), undo: new("none"), fixture: true})
	}

	t.Run("SPECS-032 a run a test made failed starts there, and the moves of the code after a setup are checked from it", func(t *testing.T) {
		t.Parallel()
		l := (&log{}).add(move{tx: "1", state: new("failed"), undo: new("none"), steps: []byte(`[]`), inserted: true}).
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
		l := (&log{}).create("1", twoJobs).add(move{tx: "2", step: new("a"), state: new("waiting"), inserted: true}).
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
