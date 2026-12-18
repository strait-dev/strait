//go:build integration

package worker_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
)

// A child whose own deadline is absent or later is ended by its parent's timeout and by nothing else.
func TestRunTimeoutEndsTheRunsBelow(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)
	st := store.New(env.DB.Pool)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	t.Cleanup(server.Close)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-timeout-tree"), server.URL)
	q := newWorkerQueue(t, env)
	child := func(parentID string) *domain.JobRun {
		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, ParentRunID: parentID, TriggeredBy: domain.TriggerSpawn}
		require.NoError(t, q.Enqueue(ctx, run))
		return run
	}
	start := func(run *domain.JobRun) {
		require.NoError(t, st.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
	}

	parent := dequeuedRun(t, env, job)
	queued, running, finished := child(parent.ID), child(parent.ID), child(parent.ID)
	start(running)
	start(finished)
	later := child(parent.ID)
	_, err := env.DB.Pool.Exec(ctx, `UPDATE runs SET deadline_at = now() + interval '1 hour' WHERE id = $1`, later.ID)
	require.NoError(t, err)
	grandchild := child(finished.ID)
	require.NoError(t, st.UpdateRunStatus(ctx, finished.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))
	stranger := dequeuedRun(t, env, job)
	// The deadline is set after the children exist, so none of them took it over.
	_, err = env.DB.Pool.Exec(ctx, `UPDATE runs SET deadline_at = now() - interval '1 second' WHERE id = $1`, parent.ID)
	require.NoError(t, err)
	claimed, err := st.GetRun(ctx, parent.ID)
	require.NoError(t, err)

	newDispatchNode(t, env, loopbackHTTPClient()).ExecuteForTest(ctx, claimed)

	assert.Zero(t, calls.Load(), "a run past its deadline is not called")
	assert.Equal(t, domain.RunStateTimedOut, runStatus(t, st, parent.ID))
	for name, want := range map[string]struct {
		run   *domain.JobRun
		state domain.RunStateName
	}{
		"RUNS-492 a queued child is canceled":                           {queued, domain.RunStateCanceled},
		"RUNS-492 a running child is canceled":                          {running, domain.RunStateCanceled},
		"RUNS-492 a child with a later deadline is canceled":            {later, domain.RunStateCanceled},
		"RUNS-492 a run below a finished child is canceled":             {grandchild, domain.RunStateCanceled},
		"RUNS-492 a finished child keeps its end":                       {finished, domain.RunStateCompleted},
		"RUNS-492 a run of the same job outside the tree is left as is": {stranger, domain.RunStateRunning},
	} {
		t.Run(name, func(t *testing.T) { assert.Equal(t, want.state, runStatus(t, st, want.run.ID)) })
	}
}

// A poison pill ends its run early, and that end enters the dead letters under the same cap as any other.
func TestPoisonPillUnderADeadLetterCap(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	broken := &domain.EndpointError{StatusCode: 500, Body: "broken"}

	// endTwo ends two runs of a job by their first error, under a cap of one dead letter.
	endTwo := func(t *testing.T, policy deadletter.Policy) (st *store.Queries, job *domain.Job, first, second *domain.JobRun) {
		t.Helper()
		mustCleanEnv(t, ctx)
		st = store.New(env.DB.Pool)
		job = mustCreateJob(t, ctx, st, testutil.ID("project-poison-cap"), "http://localhost")
		job.PoisonPillThreshold, job.MaxAttempts = new(1), 10
		pool := worker.NewPool(1)
		exec := worker.NewExecutor(worker.ExecutorConfig{
			Pool: pool, Queue: newWorkerQueue(t, env), Store: st, TxPool: env.DB.Pool, HTTPClient: loopbackHTTPClient(),
			PollInterval: time.Hour, HeartbeatInterval: time.Hour, WebhookMaxAttempts: 1, JWTSigningKey: integrationRunTokenKey,
			DeadLetterCap: deadletter.NewCap(st, deadletter.Limits{MaxPerJob: 1, Policy: policy}, nil),
		})
		t.Cleanup(func() {
			exec.CloseCache()
			_ = pool.Shutdown(context.Background())
		})
		ended := make([]*domain.JobRun, 2)
		for i := range ended {
			run, err := st.GetRun(ctx, dequeuedRun(t, env, job).ID)
			require.NoError(t, err)
			require.True(t, exec.FailForTest(ctx, run, job, broken), "the end of run %d was written", i)
			ended[i], err = st.GetRun(ctx, run.ID)
			require.NoError(t, err)
		}
		return st, job, ended[0], ended[1]
	}

	t.Run("RUNS-493 drop_oldest keeps the newest poison pill and hides the one before", func(t *testing.T) {
		st, job, first, second := endTwo(t, deadletter.DropOldest)

		assert.Equal(t, domain.RunStateDeadLetter, second.Status)
		assert.Contains(t, second.Error, "poison pill detected")
		depth, err := st.DLQDepth(ctx, job.ProjectID, job.ID)
		require.NoError(t, err)
		assert.Equal(t, 1, depth)
		var kept string
		require.NoError(t, env.DB.Pool.QueryRow(ctx,
			`SELECT id FROM runs WHERE definition_id = $1 AND state = 'dead_letter' AND visible_until IS NULL`, job.ID).Scan(&kept))
		assert.Equal(t, second.ID, kept, "run %s made room", first.ID)
	})

	t.Run("RUNS-493 reject ends the poison pill failed and names the full queue", func(t *testing.T) {
		st, job, first, second := endTwo(t, deadletter.Reject)

		assert.Equal(t, domain.RunStateDeadLetter, first.Status)
		assert.Equal(t, domain.RunStateFailed, second.Status)
		assert.Contains(t, second.Error, "poison pill detected")
		assert.Contains(t, second.Error, "dlq overflow")
		depth, err := st.DLQDepth(ctx, job.ProjectID, job.ID)
		require.NoError(t, err)
		assert.Equal(t, 1, depth)
	})
}
