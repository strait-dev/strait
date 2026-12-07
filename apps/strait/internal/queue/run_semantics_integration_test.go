//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPgQue_SnoozedRunWakes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	q := mustPgQueQueue(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-snooze"))
	pgQueLimitJob(t, ctx, job.ID, 1)

	claimOne := func(t *testing.T) []domain.JobRun {
		t.Helper()
		require.NoError(t, q.ForceTick(ctx, "http"))
		claimed, err := q.DequeueN(ctx, 5)
		require.NoError(t, err)
		return claimed
	}
	newRun := func() *domain.JobRun {
		return &domain.JobRun{
			ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, Status: domain.RunStateQueued,
			Attempt: 1, Priority: 5, TriggeredBy: domain.TriggerManual,
		}
	}

	snoozed := newRun()
	require.NoError(t, q.Enqueue(ctx, snoozed))
	require.Len(t, claimOne(t), 1)
	require.NoError(t, st.SnoozeRunWithLock(ctx, snoozed.ID, domain.RunStateRunning, domain.RunStateWaiting,
		map[string]any{"next_retry_at": time.Now().Add(time.Hour)}))

	t.Run("RUNS-168 a snoozed run holds no slot, made no start, and stays asleep", func(t *testing.T) {
		assert.Zero(t, pgQueSlots(t, ctx, job.ID))
		var outcome string
		var attempt int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT a.outcome, r.attempt FROM runs r
			JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
			WHERE r.id = $1`, snoozed.ID).Scan(&outcome, &attempt))
		assert.Equal(t, "canceled", outcome)
		assert.Equal(t, 1, attempt)

		promoted, err := q.ActivateDueRuns(ctx, 10)
		require.NoError(t, err)
		assert.Zero(t, promoted)
	})

	holder := newRun()
	require.NoError(t, q.Enqueue(ctx, holder))
	claimed := claimOne(t)
	require.Len(t, claimed, 1)
	require.Equal(t, holder.ID, claimed[0].ID)

	t.Run("RUNS-171 a woken run is queued and passes the concurrency limit again", func(t *testing.T) {
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET next_retry_at = now() WHERE id = $1`, snoozed.ID)
		require.NoError(t, err)

		promoted, err := q.ActivateDueRuns(ctx, 10)
		require.NoError(t, err)
		require.EqualValues(t, 1, promoted)
		state, _ := pgQueRunState(t, ctx, snoozed.ID)
		require.Equal(t, domain.RunStateQueued, state)
		assert.Empty(t, claimOne(t), "the limit is full")

		require.NoError(t, st.UpdateRunStatus(ctx, holder.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))
		// The refused event is delayed; the reconciler sends the run again.
		_, err = testDB.Pool.Exec(ctx,
			`UPDATE strait_pgque_ready_events SET emitted_at = now() - interval '1 hour' WHERE run_id = $1`, snoozed.ID)
		require.NoError(t, err)
		resent, err := q.ReconcileReadyRuns(ctx, 10)
		require.NoError(t, err)
		require.EqualValues(t, 1, resent)
		next := claimOne(t)
		require.Len(t, next, 1)
		assert.Equal(t, snoozed.ID, next[0].ID)
		assert.Equal(t, 1, next[0].Attempt)
	})
}

// R2 is the model finding that a run claimed through the queue could not be
// paused or put into waiting.
func TestPgQue_ClaimedRunCanSuspend(t *testing.T) {
	for _, target := range []domain.RunStateName{domain.RunStatePaused, domain.RunStateWaiting} {
		t.Run("R2 a claimed run moves to "+string(target), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			mustClean(t, ctx)
			st := mustStore(t)
			q := mustPgQueQueue(t)
			job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-suspend"))
			run := &domain.JobRun{
				ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, Status: domain.RunStateQueued,
				Attempt: 1, TriggeredBy: domain.TriggerManual,
			}
			require.NoError(t, q.Enqueue(ctx, run))
			require.NoError(t, q.ForceTick(ctx, "http"))
			claimed, err := q.DequeueN(ctx, 1)
			require.NoError(t, err)
			require.Len(t, claimed, 1)

			require.NoError(t, st.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, target, map[string]any{}))

			state, _ := pgQueRunState(t, ctx, run.ID)
			assert.Equal(t, target, state)
			assert.Zero(t, pgQueSlots(t, ctx, job.ID))
		})
	}
}
