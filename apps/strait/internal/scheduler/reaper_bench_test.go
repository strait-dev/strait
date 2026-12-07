//go:build integration

package scheduler

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// BenchmarkReapStale1000 is one reaper pass over the 1,000 runs a lost fleet
// leaves behind: "retry" requeues them, "deadletter" ends them under the
// default dead-letter cap.
func BenchmarkReapStale1000(b *testing.B) {
	b.Run("retry", func(b *testing.B) { benchmarkReapStale(b, 3) })
	b.Run("deadletter", func(b *testing.B) { benchmarkReapStale(b, 1) })
}

func benchmarkReapStale(b *testing.B, maxAttempts int) {
	const stale = 1000
	ctx := context.Background()
	tdb := schedulerIntegrationDB(b, ctx)

	counter := &testutil.RoundTrips{}
	pool, err := tdb.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	traced := store.New(pool)
	// A log line per run would bury the result.
	quiet := slog.New(slog.DiscardHandler)
	previous := slog.Default()
	slog.SetDefault(quiet)
	b.Cleanup(func() { slog.SetDefault(previous) })
	reaper := NewReaper(traced, time.Hour, 5*time.Minute, 0, 0, false, nil).
		WithDeadLetterCap(worker.NewDLQCapEnforcer(traced, worker.DLQCapConfig{
			MaxPerJob:     1000,
			MaxPerProject: 10000,
			Policy:        worker.DLQOverflowDropOldest,
		}, quiet))

	var trips int64
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		require.NoError(b, tdb.CleanTables(ctx))
		seedStaleRuns(b, ctx, tdb, maxAttempts, 1, stale)
		counter.Reset()
		b.StartTimer()

		reaper.reapStale(ctx)

		b.StopTimer()
		trips += counter.Count()
		var left int
		require.NoError(b, tdb.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE state = $1`, domain.RunStateRunning).Scan(&left))
		require.Zero(b, left, "the pass moves every stale run")
		b.StartTimer()
	}
	b.ReportMetric(float64(trips)/float64(b.N), "rt/op")
}

// seedStaleRuns leaves count runs, spread over jobs jobs of one project, running
// with a heartbeat ten minutes old.
func seedStaleRuns(tb testing.TB, ctx context.Context, tdb *testutil.TestDB, maxAttempts, jobs, count int) {
	tb.Helper()
	st := store.New(tdb.Pool)
	producer := queue.NewPgQueQueue(tdb.Pool, queue.NewPostgresRunWriter(tdb.Pool), queue.PgQueConfig{})
	projectID := testutil.ID("reap-project")
	jobIDs := make([]string, jobs)
	for i := range jobIDs {
		id := uuid.Must(uuid.NewV7()).String()
		slug := "reap-" + id
		job := testutil.MustCreateJob(tb, ctx, st, &testutil.JobOpts{ID: &id, ProjectID: &projectID, Slug: &slug, MaxAttempts: &maxAttempts})
		jobIDs[i] = job.ID
	}
	for i := range count {
		run := &domain.JobRun{ID: uuid.Must(uuid.NewV7()).String(), JobID: jobIDs[i%jobs], ProjectID: projectID}
		require.NoError(tb, producer.Enqueue(ctx, run))
		require.NoError(tb, st.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
	}
	_, err := tdb.Pool.Exec(ctx, `UPDATE run_attempts SET heartbeat_at = now() - interval '10 minutes' WHERE outcome IS NULL`)
	require.NoError(tb, err)
}
