//go:build integration

package queue_test

import (
	"context"
	"fmt"
	"maps"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// walPosition is the end of the write-ahead log, as a byte offset.
func walPosition(b *testing.B, ctx context.Context) int64 {
	b.Helper()
	var position int64
	require.NoError(b, testDB.Pool.QueryRow(ctx,
		`SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint`).Scan(&position))
	return position
}

type lifecycleBench struct {
	producer *queue.PgQueQueue
	consumer *queue.PgQueQueue
	job      *domain.Job
	counter  *testutil.RoundTrips
	store    *store.Queries
}

func newLifecycleBench(b *testing.B, ctx context.Context, name string, window int) lifecycleBench {
	b.Helper()
	require.NoError(b, testDB.CleanTables(ctx))
	projectID := testutil.ID(name + "-project")
	job := testutil.MustCreateJob(b, ctx, store.New(testDB.Pool), &testutil.JobOpts{ProjectID: &projectID})

	counter := &testutil.RoundTrips{}
	pool, err := testDB.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	config := queue.PgQueConfig{TickInterval: 10 * time.Millisecond, ConsumerName: name + "-" + newID(), ReceiveWindow: window}
	l := lifecycleBench{
		producer: queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), config),
		consumer: queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), config),
		job:      job,
		counter:  counter,
		store:    store.New(pool),
	}
	// The first claim registers the consumer and caches the route.
	_, err = l.consumer.DequeueN(ctx, window)
	require.NoError(b, err)
	return l
}

// claimed enqueues size runs and claims them all. STRAIT_BENCH_TRACED=1 gives each a trace.
func (l lifecycleBench) claimed(b *testing.B, ctx context.Context, size int) []domain.JobRun {
	b.Helper()
	var metadata map[string]string
	if os.Getenv("STRAIT_BENCH_TRACED") == "1" {
		metadata = map[string]string{domain.RunMetadataTraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
	}
	for range size {
		require.NoError(b, l.producer.Enqueue(ctx, &domain.JobRun{
			ID: newID(), JobID: l.job.ID, ProjectID: l.job.ProjectID, Priority: 1, Metadata: maps.Clone(metadata),
		}))
	}
	require.NoError(b, l.producer.ForceTick(ctx, "http"))
	runs := make([]domain.JobRun, 0, size)
	for len(runs) < size {
		batch, err := l.consumer.DequeueN(ctx, size-len(runs))
		require.NoError(b, err)
		require.NotEmpty(b, batch)
		runs = append(runs, batch...)
	}
	return runs
}

// BenchmarkRunLifecycle takes 100 runs from enqueue to completed and reports the
// write-ahead log bytes one run costs: without a heartbeat, as for a run shorter
// than the heartbeat interval, and with three.
func BenchmarkRunLifecycle(b *testing.B) {
	for _, beats := range []int{0, 3} {
		b.Run(fmt.Sprintf("beats=%d", beats), func(b *testing.B) { benchmarkRunLifecycle(b, beats) })
	}
}

func benchmarkRunLifecycle(b *testing.B, beats int) {
	b.Helper()
	const size = 100
	ctx := context.Background()
	l := newLifecycleBench(b, ctx, "lifecycle-bench", size)

	cycle := func() {
		runs := l.claimed(b, ctx, size)
		ids := make([]string, len(runs))
		claims := make(map[string]int64, len(runs))
		for i, run := range runs {
			ids[i] = run.ID
			claims[run.ID] = run.ClaimGeneration
		}
		claimCtx := store.WithRunClaims(ctx, claims)
		for range beats {
			require.NoError(b, l.store.BatchUpdateHeartbeat(claimCtx, ids))
		}
		for _, run := range runs {
			require.NoError(b, l.store.UpdateRunStatus(claimCtx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))
		}
	}

	cycle()
	_, err := testDB.Pool.Exec(ctx, "CHECKPOINT")
	require.NoError(b, err)
	start := walPosition(b, ctx)
	b.ReportAllocs()
	for b.Loop() {
		cycle()
	}
	b.StopTimer()
	b.ReportMetric(float64(walPosition(b, ctx)-start)/float64(b.N*size), "wal-B/run")
}

// BenchmarkHeartbeat1 beats 100 running runs one statement at a time, as the SDK heartbeat does,
// and reports the write-ahead log bytes one beat costs.
func BenchmarkHeartbeat1(b *testing.B) {
	const size = 100
	ctx := context.Background()
	l := newLifecycleBench(b, ctx, "heartbeat1-bench", size)
	runs := l.claimed(b, ctx, size)

	beat := func() {
		for _, run := range runs {
			require.NoError(b, l.store.UpdateHeartbeat(ctx, run.ID))
		}
	}
	beat()
	_, err := testDB.Pool.Exec(ctx, "CHECKPOINT")
	require.NoError(b, err)
	l.counter.Reset()
	start := walPosition(b, ctx)
	b.ReportAllocs()
	for b.Loop() {
		beat()
	}
	b.StopTimer()
	b.ReportMetric(float64(walPosition(b, ctx)-start)/float64(b.N*size), "wal-B/beat")
	l.counter.Report(b, b.N)
}

// BenchmarkHeartbeat beats 100 running runs at once and reports the write-ahead
// log bytes and round trips one beat of one run costs.
func BenchmarkHeartbeat(b *testing.B) {
	const size = 100
	ctx := context.Background()
	l := newLifecycleBench(b, ctx, "heartbeat-bench", size)
	runs := l.claimed(b, ctx, size)
	ids := make([]string, len(runs))
	for i, run := range runs {
		ids[i] = run.ID
	}

	beat := func() { require.NoError(b, l.store.BatchUpdateHeartbeat(ctx, ids)) }
	beat()
	_, err := testDB.Pool.Exec(ctx, "CHECKPOINT")
	require.NoError(b, err)
	l.counter.Reset()
	start := walPosition(b, ctx)
	b.ReportAllocs()
	for b.Loop() {
		beat()
	}
	b.StopTimer()
	b.ReportMetric(float64(walPosition(b, ctx)-start)/float64(b.N*size), "wal-B/beat")
	l.counter.Report(b, b.N)
}
