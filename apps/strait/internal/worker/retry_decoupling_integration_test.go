//go:build integration

package worker_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// TestRetry_FailedAttemptSetsRetryTimer verifies that a transient failure
// queues the next attempt with its retry time on the run.
func TestRetry_FailedAttemptSetsRetryTimer(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("boom"))
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-retry-timer"), srv.URL)
	job.MaxAttempts = 3
	require.NoError(t, st.UpdateJob(ctx, testutil.AccessProjectScope(job.ProjectID), job))

	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
	require.NoError(t, q.Enqueue(ctx,
		run))

	exec, _ := newExecutor(t, env, srv.URL, 2, srv.Client())
	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go exec.Run(execCtx)

	deadline := time.After(10 * time.Second)
	for {
		select {
		case <-deadline:
			require.Fail(t, "timed out waiting for retry to be scheduled")
		default:
		}

		var state domain.RunStateName
		var attempt int
		var scheduled bool
		require.NoError(t, env.DB.Pool.QueryRow(ctx,
			`SELECT state, attempt, next_retry_at IS NOT NULL FROM runs WHERE id = $1`,
			run.ID).Scan(&state, &attempt, &scheduled))
		if !scheduled {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		require.Equal(t, domain.RunStateQueued, state)
		require.Equal(t, 2, attempt)
		return
	}
}

// TestRetry_DequeueRespectsRetryTimer verifies a run with a future retry time is
// not claimable before the time passes, and becomes claimable after.
func TestRetry_DequeueRespectsRetryTimer(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-retry-dequeue-gate"), srv.URL)

	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
	require.NoError(t, q.Enqueue(ctx,
		run))

	_, err := env.DB.Pool.Exec(ctx,
		`UPDATE runs SET next_retry_at = now() + interval '2 seconds' WHERE id = $1`, run.ID)
	require.NoError(t, err)

	batch, err := q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.Empty(t, batch)

	time.Sleep(3 * time.Second)

	promoted, err := q.ActivateDueRuns(ctx, 1)
	require.NoError(t, err)
	require.EqualValues(t, 1, promoted)
	require.NoError(t, q.ForceTick(ctx,
		"http"))

	var batch2 []domain.JobRun
	deadline := time.Now().Add(5 * time.Second)
	for len(batch2) == 0 && time.Now().Before(deadline) {
		require.NoError(t, q.ForceTick(ctx,
			"http"))

		var dequeueErr error
		batch2, dequeueErr = q.DequeueN(ctx, 1)
		require.NoError(t, dequeueErr)

		if len(batch2) == 0 {
			time.Sleep(50 * time.Millisecond)
		}
	}
	require.Len(t, batch2, 1, "the run is claimed once its retry is released")
	require.Equal(t, run.ID, batch2[0].ID)
}

// TestRetry_CompletedRunIsFinal verifies a successful attempt ends the run
// without passing through another terminal state.
func TestRetry_CompletedRunIsFinal(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-retry-completed"), srv.URL)

	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
	require.NoError(t, q.Enqueue(ctx,
		run))

	exec, _ := newExecutor(t, env, srv.URL, 2, srv.Client())
	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go exec.Run(execCtx)

	deadline := time.After(10 * time.Second)
	for {
		select {
		case <-deadline:
			require.Fail(t, "timed out waiting for terminal completion")
		default:
		}
		got, err := st.GetRun(ctx, run.ID)
		require.NoError(t, err)

		if got.Status == domain.RunStateCompleted {
			return
		}
		require.False(t, got.Status.
			IsTerminal())

		time.Sleep(50 * time.Millisecond)
	}
}
