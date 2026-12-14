//go:build integration

package scheduler

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/pipelines"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

func cleanSchedulerBenchDB(b *testing.B, ctx context.Context) *testutil.TestDB {
	b.Helper()
	schedulerTestDBOnce.once.Do(func() {
		schedulerTestDBOnce.db, schedulerTestDBOnce.err = testutil.SetupSharedTestDB(ctx, "../../migrations", "scheduler")
	})
	require.NoError(b, schedulerTestDBOnce.err)
	require.NoError(b, schedulerTestDBOnce.db.CleanTables(ctx))
	return schedulerTestDBOnce.db
}

func makeSleepsDue(b *testing.B, ctx context.Context, db *testutil.TestDB) time.Time {
	b.Helper()
	var due time.Time
	require.NoError(b, db.Pool.QueryRow(ctx, `
		WITH due AS (SELECT clock_timestamp() AS at),
		moved AS (UPDATE timers SET fire_at = (SELECT at FROM due) WHERE kind = 'sleep')
		SELECT at FROM due, pg_notify('strait_timers', '')`).Scan(&due))
	return due
}

// newSleepDrain starts the timer leader over the seeded sleeps and returns what
// waits for it to wake them all.
func newSleepDrain(b *testing.B, db *testutil.TestDB) func(context.Context, func() bool) {
	b.Helper()
	ctx := context.Background()
	// The seed writes the triggers directly, so it writes their timers too.
	_, err := db.Pool.Exec(ctx, `
		INSERT INTO timers (kind, subject_id, project_id, fire_at)
		SELECT 'sleep', id, project_id, expires_at FROM event_triggers WHERE status = 'waiting';
		ANALYZE timers`)
	require.NoError(b, err)

	logger := slog.New(slog.DiscardHandler)
	queries := store.New(db.Pool)
	q := queue.NewPgQueQueue(db.Pool, queue.NewPostgresRunWriter(db.Pool), queue.PgQueConfig{ConsumerName: "sleep-bench"})
	engine := pipelines.NewPipelineEngine(queries, q, logger)
	callback := pipelines.NewStepCallback(queries, engine, logger)
	driver := pipelines.NewTimerDriver(queries, callback, db.Pool.Config().ConnString(), logger)

	runCtx, cancel := context.WithCancel(ctx)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		driver.Run(runCtx)
	}()
	return func(_ context.Context, done func() bool) {
		for !done() {
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		<-stopped
	}
}
