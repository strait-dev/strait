//go:build integration

package worker_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
	"strait/internal/workers"
)

type unsentDispatcher struct{ closesNothing }

func (unsentDispatcher) WorkerDispatch(context.Context, *domain.JobRun, *domain.Job) (*workertask.Result, error) {
	return nil, workers.ErrCallNotSent
}

// lostAnswerStore makes the first moves of a run to waiting fail for the caller, in the way move says.
type lostAnswerStore struct {
	*store.Queries
	lost  int
	move  func(ctx context.Context, write func() error)
	tries int
	last  error
}

func (s *lostAnswerStore) SnoozeRunWithLock(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error {
	s.tries++
	write := func() error { return s.Queries.SnoozeRunWithLock(ctx, id, from, to, fields) }
	if s.tries <= s.lost {
		s.move(context.WithoutCancel(ctx), write)
		return context.DeadlineExceeded
	}
	s.last = write()
	return s.last
}

func TestUnsentCallMovesItsRunToWaiting(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	st := store.New(env.DB.Pool)

	claimOf := func(t *testing.T, runID string) (generation int64) {
		t.Helper()
		require.NoError(t, env.DB.Pool.QueryRow(ctx, `SELECT ready_generation FROM runs WHERE id = $1`, runID).Scan(&generation))
		return generation
	}
	execute := func(t *testing.T, fake *lostAnswerStore) (before, after *domain.JobRun) {
		t.Helper()
		mustCleanEnv(t, ctx)
		job := mustCreateWorkerModeJob(t, ctx, st, testutil.ID("project-unsent"))
		runID := dequeuedRun(t, env, job).ID
		before, err := st.GetRun(ctx, runID)
		require.NoError(t, err)
		before.ClaimGeneration = claimOf(t, runID)
		pool := worker.NewPool(1)
		exec := worker.NewExecutor(worker.ExecutorConfig{
			Pool: pool, Queue: newWorkerQueue(t, env), Store: fake, TxPool: env.DB.Pool, HTTPClient: loopbackHTTPClient(),
			PollInterval: time.Hour, HeartbeatInterval: time.Hour, JWTSigningKey: integrationRunTokenKey,
			WorkerDispatcher: unsentDispatcher{},
		})
		t.Cleanup(func() {
			exec.CloseCache()
			_ = pool.Shutdown(context.Background())
		})
		exec.ExecuteForTest(ctx, before)
		after, err = st.GetRun(ctx, runID)
		require.NoError(t, err)
		return before, after
	}

	t.Run("WRK-266 after tries that the database did not answer, on the same attempt", func(t *testing.T) {
		fake := &lostAnswerStore{Queries: st, lost: 2, move: func(context.Context, func() error) {}}
		before, after := execute(t, fake)
		assert.Equal(t, domain.RunStateWaiting, after.Status)
		assert.Equal(t, before.Attempt, after.Attempt)
		assert.Equal(t, 3, fake.tries)
	})

	t.Run("WRK-266 a try after a lost answer does not move the run of a later claim", func(t *testing.T) {
		var runID string
		fake := &lostAnswerStore{Queries: st, lost: 1}
		fake.move = func(_ context.Context, write func() error) {
			require.NoError(t, write())
			require.NoError(t, env.DB.Pool.QueryRow(ctx, `SELECT id::text FROM runs WHERE state = 'waiting'`).Scan(&runID))
			require.NoError(t, st.UpdateRunStatus(ctx, runID, domain.RunStateWaiting, domain.RunStateQueued, nil))
			require.NoError(t, st.UpdateRunStatus(ctx, runID, domain.RunStateQueued, domain.RunStateRunning, nil))
		}
		before, after := execute(t, fake)
		require.Greater(t, claimOf(t, after.ID), before.ClaimGeneration, "the run was claimed again")
		assert.Equal(t, domain.RunStateRunning, after.Status, "another executor holds the run")
		assert.Equal(t, 2, fake.tries)
		require.ErrorIs(t, fake.last, store.ErrRunConflict)
	})
}
