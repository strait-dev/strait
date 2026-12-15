//go:build integration

package worker_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
)

// BenchmarkFailAttempt ends attempts that failed, one at a time: one that is retried, and one
// that was the last. roundtrips/op is the number of statements the end of an attempt costs.
func BenchmarkFailAttempt(b *testing.B) {
	b.Run("retry", func(b *testing.B) { benchmarkFailAttempt(b, 5, domain.RunStateQueued) })
	b.Run("dead_letter", func(b *testing.B) { benchmarkFailAttempt(b, 1, domain.RunStateDeadLetter) })
}

func benchmarkFailAttempt(b *testing.B, maxAttempts int, want domain.RunStateName) {
	b.Helper()
	ctx := context.Background()
	env := mustEnv(b)
	require.NoError(b, env.Clean(ctx))
	st := store.New(env.DB.Pool)
	job := mustCreateJob(b, ctx, st, testutil.ID("project-fail-bench"), "https://example.com/endpoint")

	counter := &testutil.RoundTrips{}
	pool, err := env.DB.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	workers := worker.NewPool(1)
	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool:              workers,
		Queue:             newWorkerQueue(b, env),
		Store:             store.New(pool),
		TxPool:            pool,
		CompletionWindow:  benchWindow(b),
		PollInterval:      time.Hour,
		HeartbeatInterval: time.Hour,
		JWTSigningKey:     integrationRunTokenKey,
	})
	exec.SetLoggerForTest(slog.New(slog.DiscardHandler))
	b.Cleanup(func() {
		exec.CloseCache()
		_ = workers.Shutdown(context.Background())
	})

	queue := newWorkerQueue(b, env)
	runs := make([]*domain.JobRun, b.N)
	for i := range runs {
		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, MaxAttemptsOverride: maxAttempts}
		require.NoError(b, queue.Enqueue(ctx, run))
		require.NoError(b, st.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now()}))
		run, err = st.GetRun(ctx, run.ID)
		require.NoError(b, err)
		require.NoError(b, env.DB.Pool.QueryRow(ctx, `SELECT ready_generation FROM runs WHERE id = $1`, run.ID).Scan(&run.ClaimGeneration))
		runs[i] = run
	}
	failure := &dispatch.TargetRejectedError{Status: 500, Body: "boom"}

	counter.Reset()
	b.ReportAllocs()
	b.ResetTimer()
	for _, run := range runs {
		if !exec.FailForTest(ctx, run, job, failure) {
			b.Fatal("the attempt did not end")
		}
	}
	b.StopTimer()
	counter.Report(b, b.N)
	ended, err := st.GetRun(ctx, runs[0].ID)
	require.NoError(b, err)
	require.Equal(b, want, ended.Status)
}
