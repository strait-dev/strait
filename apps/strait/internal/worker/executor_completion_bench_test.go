//go:build integration

package worker_test

import (
	"cmp"
	"context"
	"encoding/json"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/worker"
)

// BenchmarkComplete1 completes runs one at a time; BenchmarkComplete32 has 32
// completions in flight, the shape of a busy worker. Each completion writes the
// run move and the job webhook delivery.
func BenchmarkComplete1(b *testing.B) { benchmarkComplete(b, 1) }

func BenchmarkComplete32(b *testing.B) { benchmarkComplete(b, 32) }

func benchmarkComplete(b *testing.B, concurrency int) {
	b.Helper()
	ctx := context.Background()
	exec, job, runs, counter := completionBench(b, concurrency)

	latencies := make([]time.Duration, b.N)
	var next atomic.Int64
	counter.Reset()
	b.ReportAllocs()
	b.ResetTimer()
	wg := tasks.New(b)
	for range concurrency {
		wg.Go(func() {
			for i := int(next.Add(1)) - 1; i < len(runs); i = int(next.Add(1)) - 1 {
				start := time.Now()
				err := exec.CompleteForTest(ctx, runs[i], job)
				latencies[i] = time.Since(start)
				if err != nil {
					b.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	b.StopTimer()
	reportCompletions(b, counter, latencies)
}

// BenchmarkCompleteAtRate completes runs that end at random moments, COMPLETE_RATE of them a second (1,200
// when it is not set). It shows what a completion window trades: the round trips of a run, each a commit,
// against how long the run waits. Run it with -benchtime=5000x and STRAIT_TEST_POSTGRES_ARGS="fsync=on".
func BenchmarkCompleteAtRate(b *testing.B) {
	ctx := context.Background()
	rate, err := strconv.ParseFloat(cmp.Or(os.Getenv("COMPLETE_RATE"), "1200"), 64)
	require.NoError(b, err)
	exec, job, runs, counter := completionBench(b, 64)

	latencies := make([]time.Duration, b.N)
	counter.Reset()
	b.ResetTimer()
	wg := tasks.New(b)
	due := time.Now()
	for i, run := range runs {
		due = due.Add(time.Duration(rand.ExpFloat64() / rate * float64(time.Second)))
		time.Sleep(time.Until(due))
		wg.Go(func() {
			start := time.Now()
			if err := exec.CompleteForTest(ctx, run, job); err != nil {
				b.Error(err)
			}
			latencies[i] = time.Since(start)
		})
	}
	wg.Wait()
	b.StopTimer()
	reportCompletions(b, counter, latencies)
}

// completionBench returns an executor, b.N claimed runs of one job with a webhook, and the counter of the
// executor's round trips.
func completionBench(b *testing.B, concurrency int) (*worker.Executor, *domain.Job, []*domain.JobRun, *testutil.RoundTrips) {
	b.Helper()
	ctx := context.Background()
	env := mustEnv(b)
	require.NoError(b, env.Clean(ctx))
	st := store.New(env.DB.Pool)
	job := mustCreateJob(b, ctx, st, testutil.ID("project-complete-bench"), "https://example.com/endpoint")
	job.WebhookURL = "https://example.com/webhook"
	_, err := env.DB.Pool.Exec(ctx, `UPDATE jobs SET webhook_url = $2 WHERE id = $1`, job.ID, job.WebhookURL)
	require.NoError(b, err)

	counter := &testutil.RoundTrips{}
	pool, err := env.DB.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	workers := worker.NewPool(concurrency)
	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool:               workers,
		Queue:              newWorkerQueue(b, env),
		Store:              store.New(pool),
		TxPool:             pool,
		CompletionWindow:   benchWindow(b),
		PollInterval:       time.Hour,
		HeartbeatInterval:  time.Hour,
		WebhookMaxAttempts: 3,
		JWTSigningKey:      integrationRunTokenKey,
	})
	b.Cleanup(func() {
		exec.CloseCache()
		_ = workers.Shutdown(context.Background())
	})

	// One completion outside the measurement fills the subscription cache.
	require.NoError(b, exec.CompleteForTest(ctx, dequeuedRun(b, env, job), job))
	queue := newWorkerQueue(b, env)
	runs := make([]*domain.JobRun, b.N)
	for i := range runs {
		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
		require.NoError(b, queue.Enqueue(ctx, run))
		require.NoError(b, st.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		run.Status, run.Attempt, run.Result = domain.RunStateRunning, 1, json.RawMessage(`{"ok":true}`)
		require.NoError(b, env.DB.Pool.QueryRow(ctx, `SELECT ready_generation FROM runs WHERE id = $1`, run.ID).Scan(&run.ClaimGeneration))
		runs[i] = run
	}

	return exec, job, runs, counter
}

func reportCompletions(b *testing.B, counter *testutil.RoundTrips, latencies []time.Duration) {
	b.Helper()
	counter.Report(b, b.N)
	slices.Sort(latencies)
	b.ReportMetric(float64(latencies[len(latencies)/2].Microseconds())/1000, "p50-ms")
	b.ReportMetric(float64(latencies[len(latencies)*99/100].Microseconds())/1000, "p99-ms")
}

// benchWindow is the default of WORKER_COMPLETION_WINDOW, or the one named in the environment
// to compare windows.
func benchWindow(b *testing.B) time.Duration {
	b.Helper()
	window, err := time.ParseDuration(cmp.Or(os.Getenv("WORKER_COMPLETION_WINDOW"), "5ms"))
	require.NoError(b, err)
	return window
}
