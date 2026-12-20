//go:build integration

package worker_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
)

// cancelRefused is a store whose cancel of the runs below a run fails.
type cancelRefused struct {
	*store.Queries

	asked int
}

func (s *cancelRefused) CancelDescendantsOfRuns(context.Context, []string, time.Time, string) (store.CanceledDescendants, error) {
	s.asked++
	return store.CanceledDescendants{}, errors.New("the database went away")
}

func TestRUNS492_AFailedCancelOfTheRunsBelowIsDoneByTheTimer(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)
	st := store.New(env.DB.Pool)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-timeout-retry"), "http://localhost")
	q := newWorkerQueue(t, env)
	parent := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, RunTimeoutSecsOverride: 3600}
	require.NoError(t, q.Enqueue(ctx, parent))
	require.NoError(t, st.UpdateRunStatus(ctx, parent.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
	child := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, ParentRunID: parent.ID, TriggeredBy: domain.TriggerSpawn}
	require.NoError(t, q.Enqueue(ctx, child))
	_, err := env.DB.Pool.Exec(ctx, `DELETE FROM timers WHERE subject_id = $1`, child.ID)
	require.NoError(t, err)
	_, err = env.DB.Pool.Exec(ctx, `UPDATE runs SET deadline_at = now() - interval '1 second' WHERE id = $1`, parent.ID)
	require.NoError(t, err)
	claimed, err := st.GetRun(ctx, parent.ID)
	require.NoError(t, err)

	refusing := &cancelRefused{Queries: st}
	pool := worker.NewPool(1)
	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool: pool, Queue: q, Store: refusing, TxPool: env.DB.Pool, HTTPClient: loopbackHTTPClient(),
		PollInterval: time.Hour, HeartbeatInterval: time.Hour, WebhookMaxAttempts: 1, JWTSigningKey: integrationRunTokenKey,
	})
	t.Cleanup(func() {
		exec.CloseCache()
		_ = pool.Shutdown(context.Background())
	})

	exec.ExecuteForTest(ctx, claimed)
	require.Equal(t, 1, refusing.asked)
	require.Equal(t, domain.RunStateTimedOut, runStatus(t, st, parent.ID))
	require.Equal(t, domain.RunStateQueued, runStatus(t, st, child.ID), "the cancel of the worker failed")

	tag, err := env.DB.Pool.Exec(ctx, `UPDATE timers SET fire_at = now() WHERE kind = 'run_deadline' AND subject_id = $1`, parent.ID)
	require.NoError(t, err)
	require.EqualValues(t, 1, tag.RowsAffected(), "the timer of the deadline outlives the end of the run")
	engine := pipelines.NewPipelineEngine(st, q, slog.New(slog.DiscardHandler))
	steps := pipelines.NewStepCallback(st, engine, slog.New(slog.DiscardHandler))
	_, err = pipelines.NewTimerDriver(st, steps, "", slog.New(slog.DiscardHandler)).FireDue(ctx)
	require.NoError(t, err)

	assert.Equal(t, domain.RunStateCanceled, runStatus(t, st, child.ID), "RUNS-492 the timer cancels what the worker could not")
}
