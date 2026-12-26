//go:build integration

package pipelines_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	"strait/internal/usage"
)

// setRun writes columns of a job run that only time or an executor would give it.
func (s *timerStack) setRun(t *testing.T, runID, assignment string) {
	t.Helper()
	_, err := s.db.Pool.Exec(context.Background(), `UPDATE runs SET `+assignment+` WHERE id = $1`, runID)
	require.NoError(t, err)
}

// pauseDuring starts the pause while write holds its transaction open, and returns when both have committed.
func (s *timerStack) pauseDuring(t *testing.T, pipelineRunID string, write func(ctx context.Context, tx pgx.Tx)) {
	t.Helper()
	ctx := context.Background()
	tx, err := s.db.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	write(ctx, tx)
	wg := tasks.New(t)
	wg.Go(func() { s.pause(t, pipelineRunID) })
	s.waitForLockWaiters(t, 1)
	require.NoError(t, tx.Commit(ctx))
	wg.Wait()
}

func TestConform_PIPE307_APauseTakesAStepFromAClaimThatCommitsMeanwhile(t *testing.T) {
	s := newTimerStack(t)
	run := s.run(t, jobStep("work"))
	work := s.step(t, run.ID, "work").JobRunID

	s.pauseDuring(t, run.ID, func(ctx context.Context, tx pgx.Tx) {
		require.NoError(t, store.New(tx).UpdateRunStatus(ctx, work, domain.RunStateQueued, domain.RunStateRunning, nil))
	})

	assert.Equal(t, domain.RunStatePaused, s.runState(t, work))
	assert.Zero(t, s.countRows(t, `SELECT count(*) FROM run_slots WHERE run_id = $1`, work), "a paused run holds no slot")
	require.NoError(t, s.callback.ResumePipelineRun(context.Background(), run.ID))
	s.claimUntil(t, work)
}

func TestConform_PIPE308_AResumeKeepsTheTimesOfAQueuedStep(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-308 a retry that is not due waits for its time", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("work"))
		work := s.step(t, run.ID, "work").JobRunID
		s.setRun(t, work, `attempt = 2, next_retry_at = now() + interval '1 hour'`)

		s.pause(t, run.ID)
		require.Equal(t, domain.RunStatePaused, s.runState(t, work))
		require.NoError(t, s.callback.ResumePipelineRun(ctx, run.ID))

		require.Equal(t, domain.RunStateQueued, s.runState(t, work))
		assert.Equal(t, 1, s.countRows(t, `SELECT count(*) FROM runs WHERE id = $1 AND next_retry_at > now() + interval '50 minutes'`, work))
		s.setRun(t, work, `next_retry_at = now()`)
		_, err := s.queue.ActivateDueRuns(ctx, 10)
		require.NoError(t, err)
		s.claimUntil(t, work)
	})

	t.Run("PIPE-308 a step that never started gets its start window again", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("work"))
		work := s.step(t, run.ID, "work").JobRunID
		s.pause(t, run.ID)
		// The run was queued two hours ago with one hour to start.
		s.setRun(t, work, `created_at = now() - interval '2 hours', queued_at = now() - interval '2 hours', expires_at = now() - interval '1 hour'`)

		require.NoError(t, s.callback.ResumePipelineRun(ctx, run.ID))

		expired, err := s.queries.ListExpiredRuns(ctx)
		require.NoError(t, err)
		assert.Empty(t, expired)
		assert.Equal(t, 1, s.countRows(t, `SELECT count(*) FROM runs
			WHERE id = $1 AND expires_at BETWEEN now() + interval '59 minutes' AND now() + interval '61 minutes'`, work))
	})
}

func TestConform_PIPE309_ADelayedStepDoesNotWakeInAPausedRun(t *testing.T) {
	ctx := context.Background()
	for _, delayed := range []struct {
		name  string
		state domain.RunStateName
		set   string
	}{
		{"a snoozed step", domain.RunStateWaiting, `state = 'waiting', next_retry_at = now() - interval '1 second'`},
		{"a scheduled step", domain.RunStateScheduled, `state = 'scheduled', scheduled_at = now() - interval '1 second'`},
	} {
		t.Run("PIPE-309 "+delayed.name+" waits for the resume", func(t *testing.T) {
			s := newTimerStack(t)
			run := s.run(t, jobStep("work"))
			work := s.step(t, run.ID, "work").JobRunID
			s.setRun(t, work, delayed.set)
			_, due, err := s.queries.NextRunDelay(ctx)
			require.NoError(t, err)
			require.True(t, due)
			s.pause(t, run.ID)

			released, err := s.queue.ActivateDueRuns(ctx, 10)
			require.NoError(t, err)
			assert.Zero(t, released)
			assert.Equal(t, delayed.state, s.runState(t, work))
			_, due, err = s.queries.NextRunDelay(ctx)
			require.NoError(t, err)
			assert.False(t, due, "a run the pause holds does not keep the poller awake")

			require.NoError(t, s.callback.ResumePipelineRun(ctx, run.ID))
			released, err = s.queue.ActivateDueRuns(ctx, 10)
			require.NoError(t, err)
			assert.EqualValues(t, 1, released)
			s.claimUntil(t, work)
		})

		t.Run("PIPE-309 "+delayed.name+" that wakes while the run is paused is paused with it", func(t *testing.T) {
			s := newTimerStack(t)
			run := s.run(t, jobStep("work"))
			work := s.step(t, run.ID, "work").JobRunID
			s.setRun(t, work, delayed.set)

			s.pauseDuring(t, run.ID, func(ctx context.Context, tx pgx.Tx) {
				release := store.WakeSnoozedRuns
				if delayed.state == domain.RunStateScheduled {
					release = store.ActivateScheduledRuns
				}
				woken, err := release(ctx, tx, 10)
				require.NoError(t, err)
				require.Len(t, woken, 1)
			})

			assert.Equal(t, domain.RunStatePaused, s.runState(t, work))
		})
	}
}

// PIPE-310: a person can approve the cost of a held step while its pipeline run is paused. The step starts with the
// resume, and the budget does not hold it again.
func TestConform_PIPE310_AnApprovalInAPausedRunWaitsForTheResume(t *testing.T) {
	ctx := context.Background()
	person := usage.BudgetApprover{ID: "person", Project: true, Organization: true}

	t.Run("PIPE-310 approved while paused", func(t *testing.T) {
		s, run, work, budgets, _ := heldStep(t)
		s.pause(t, run.ID)

		require.NoError(t, budgets.Approve(ctx, s.scope(t), work, person))
		assert.Equal(t, domain.RunStatePaused, s.runState(t, work), "a step of a paused run was queued")
		require.ErrorIs(t, budgets.Approve(ctx, s.scope(t), work, person), store.ErrCostHoldNotFound)

		require.NoError(t, s.callback.ResumePipelineRun(ctx, run.ID))
		s.claimUntil(t, work)
		require.NoError(t, budgets.Admit(ctx, s.claimOf(t, work)), "the approved budget lets the run pass")
	})

	t.Run("PIPE-310 the resume leaves a step that nobody approved", func(t *testing.T) {
		s, run, work, budgets, _ := heldStep(t)
		s.pause(t, run.ID)
		require.NoError(t, s.callback.ResumePipelineRun(ctx, run.ID))
		assert.Equal(t, domain.RunStatePaused, s.runState(t, work), "a resume is not an approval")

		require.NoError(t, budgets.Approve(ctx, s.scope(t), work, person))
		assert.Equal(t, domain.RunStateQueued, s.runState(t, work))
	})

	t.Run("PIPE-310 a pause waits for a release that looked before it", func(t *testing.T) {
		s, run, work, _, _ := heldStep(t)
		s.pauseDuring(t, run.ID, func(ctx context.Context, tx pgx.Tx) {
			q := store.New(tx)
			paused, err := q.LockPipelineOfRun(ctx, s.scope(t), work)
			require.NoError(t, err)
			require.False(t, paused)
			require.NoError(t, q.UpdateRunStatus(ctx, work, domain.RunStatePaused, domain.RunStateQueued, nil))
		})
		assert.Equal(t, domain.RunStatePaused, s.runState(t, work))
	})
}
