//go:build integration

package pipelines_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The timeout of an event wait ends the run that waits, and in the same transaction every unfinished run below it.
func TestRUNS492_AWaitTimeoutCancelsTheRunsBelow(t *testing.T) {
	ctx := context.Background()
	// family is a waiting run with a child that has finished, an unfinished run below that one, and a child in
	// another project.
	family := func(t *testing.T) (s *timerStack, parent string, below []string) {
		t.Helper()
		s = newTimerStack(t)
		job, err := s.queries.GetJob(ctx, s.jobID)
		require.NoError(t, err)
		elsewhere := testutil.ID("wait-elsewhere")
		_, err = s.db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, 'elsewhere') ON CONFLICT DO NOTHING`, elsewhere)
		require.NoError(t, err)
		other := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &elsewhere})

		run := s.runningJob(t)
		done := s.spawned(t, job, run.ID, domain.RunStateRunning)
		below = []string{s.spawned(t, job, done, domain.RunStateQueued), s.spawned(t, other, run.ID, domain.RunStateQueued)}
		require.NoError(t, s.queries.UpdateRunStatus(ctx, done, domain.RunStateRunning, domain.RunStateCompleted, nil))
		s.jobWait(t, run, "never")
		return s, run.ID, below
	}

	t.Run("RUNS-492 in the transaction of the timeout", func(t *testing.T) {
		s, parent, below := family(t)

		require.Equal(t, 1, s.fire(t, store.TimerEventTimeout))

		assert.Equal(t, domain.RunStateTimedOut, s.runState(t, parent))
		for _, run := range below {
			assert.Equal(t, domain.RunStateCanceled, s.runState(t, run))
		}
	})

	t.Run("RUNS-492 or not at all, and then the timer tries again", func(t *testing.T) {
		s, parent, below := family(t)
		_, err := s.db.Pool.Exec(ctx, `
			CREATE FUNCTION refuse_cancel() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'no cancel now'; END $$;
			CREATE TRIGGER refuse_cancel BEFORE UPDATE ON runs FOR EACH ROW WHEN (NEW.state = 'canceled') EXECUTE FUNCTION refuse_cancel()`)
		require.NoError(t, err)
		allow := func() error {
			_, err := s.db.Pool.Exec(ctx, `DROP TRIGGER IF EXISTS refuse_cancel ON runs; DROP FUNCTION IF EXISTS refuse_cancel()`)
			return err
		}
		t.Cleanup(func() { _ = allow() })

		s.fire(t, store.TimerEventTimeout)
		assert.Equal(t, domain.RunStateWaiting, s.runState(t, parent))
		require.Len(t, s.timers(t)[store.TimerEventTimeout], 1, "the timer stays")

		require.NoError(t, allow())
		s.fire(t, store.TimerEventTimeout)
		assert.Equal(t, domain.RunStateTimedOut, s.runState(t, parent))
		for _, run := range below {
			assert.Equal(t, domain.RunStateCanceled, s.runState(t, run))
		}
	})
}
