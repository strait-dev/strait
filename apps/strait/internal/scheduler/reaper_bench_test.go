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
			MaxPerJob:     10000,
			MaxPerProject: 1000,
			Policy:        worker.DLQOverflowDropOldest,
		}, quiet))

	st := store.New(tdb.Pool)
	producer := queue.NewPgQueQueue(tdb.Pool, queue.NewPostgresRunWriter(tdb.Pool), queue.PgQueConfig{})
	var trips int64
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		require.NoError(b, tdb.CleanTables(ctx))
		projectID := testutil.ID("reap-bench-project")
		job := testutil.MustCreateJob(b, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
		_, err := tdb.Pool.Exec(ctx, `UPDATE jobs SET max_attempts = $2 WHERE id = $1`, job.ID, maxAttempts)
		require.NoError(b, err)
		for range stale {
			run := &domain.JobRun{ID: uuid.Must(uuid.NewV7()).String(), JobID: job.ID, ProjectID: projectID}
			require.NoError(b, producer.Enqueue(ctx, run))
			require.NoError(b, st.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		}
		_, err = tdb.Pool.Exec(ctx, `UPDATE run_attempts SET heartbeat_at = now() - interval '10 minutes' WHERE outcome IS NULL`)
		require.NoError(b, err)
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
