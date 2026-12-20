//go:build integration

package pipelines_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A worker ends a run past its timeout and cancels the runs below it in a second write. What that write
// leaves, the run_deadline timer of the run cancels, however often it has to try.
func TestRUNS492_TheDeadlineTimerCancelsWhatTheWorkerLeft(t *testing.T) {
	ctx := context.Background()

	// endedParent is a run past its deadline that a worker ended, with a child that nobody canceled.
	endedParent := func(t *testing.T, end domain.RunStateName) (s *timerStack, parent, child string) {
		t.Helper()
		s = newTimerStack(t)
		run := &domain.JobRun{JobID: s.jobID, ProjectID: s.project, RunTimeoutSecsOverride: 3600}
		require.NoError(t, s.queue.Enqueue(ctx, run))
		below := &domain.JobRun{JobID: s.jobID, ProjectID: s.project, ParentRunID: run.ID, TriggeredBy: domain.TriggerSpawn}
		require.NoError(t, s.queue.Enqueue(ctx, below))
		_, err := s.db.Pool.Exec(ctx, `DELETE FROM timers WHERE subject_id = $1`, below.ID)
		require.NoError(t, err)
		_, err = s.db.Pool.Exec(ctx, `UPDATE runs SET deadline_at = NULL WHERE id = $1`, below.ID)
		require.NoError(t, err)
		s.begin(t, run.ID, time.Hour)
		require.NoError(t, s.queries.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, end, map[string]any{"finished_at": time.Now()}))
		tag, err := s.db.Pool.Exec(ctx, `UPDATE timers SET fire_at = now() WHERE kind = 'run_deadline' AND subject_id = $1`, run.ID)
		require.NoError(t, err)
		require.EqualValues(t, 1, tag.RowsAffected(), "the end of the run left its deadline timer")
		return s, run.ID, below.ID
	}
	deadlines := func(t *testing.T, s *timerStack) int {
		t.Helper()
		return len(s.timers(t)[store.TimerRunDeadline])
	}

	t.Run("RUNS-492 a worker that stops after the end leaves the cancel to the timer", func(t *testing.T) {
		s, parent, child := endedParent(t, domain.RunStateTimedOut)

		_, err := s.driver.FireDue(ctx)
		require.NoError(t, err)

		assert.Equal(t, domain.RunStateCanceled, s.runState(t, child))
		assert.Equal(t, domain.RunStateTimedOut, s.runState(t, parent))
		assert.Zero(t, deadlines(t, s))
	})

	t.Run("RUNS-492 a cancel that fails is tried again until it holds", func(t *testing.T) {
		s, parent, child := endedParent(t, domain.RunStateTimedOut)
		_, err := s.db.Pool.Exec(ctx, `
			CREATE FUNCTION refuse_cancel() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'no cancel now'; END $$;
			CREATE TRIGGER refuse_cancel BEFORE UPDATE ON runs FOR EACH ROW WHEN (NEW.state = 'canceled') EXECUTE FUNCTION refuse_cancel()`)
		require.NoError(t, err)
		allow := func() error {
			_, err := s.db.Pool.Exec(ctx, `DROP TRIGGER IF EXISTS refuse_cancel ON runs; DROP FUNCTION IF EXISTS refuse_cancel()`)
			return err
		}
		t.Cleanup(func() { _ = allow() })
		due := func() {
			_, err := s.db.Pool.Exec(ctx, `UPDATE timers SET fire_at = now() WHERE subject_id = $1`, parent)
			require.NoError(t, err)
		}

		for range 3 {
			_, err = s.driver.FireDue(ctx)
			require.NoError(t, err)
			assert.Equal(t, domain.RunStateQueued, s.runState(t, child))
			require.Equal(t, 1, deadlines(t, s), "the timer stays")
			due()
		}
		require.NoError(t, allow())
		_, err = s.driver.FireDue(ctx)
		require.NoError(t, err)

		assert.Equal(t, domain.RunStateCanceled, s.runState(t, child))
		assert.Zero(t, deadlines(t, s))
	})

	t.Run("RUNS-492 the timer of a run that ended in time leaves the runs below it alone", func(t *testing.T) {
		s, _, child := endedParent(t, domain.RunStateCompleted)

		_, err := s.driver.FireDue(ctx)
		require.NoError(t, err)

		assert.Equal(t, domain.RunStateQueued, s.runState(t, child))
	})
}
