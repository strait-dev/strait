//go:build integration

package scheduler

import (
	"context"
	"log/slog"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// sleepDrainCount is how many sleeps come due at once. STRAIT_BENCH_SLEEPS
// overrides it; 100000 is the size the numbers in a report use.
func sleepDrainCount() int {
	if n, err := strconv.Atoi(os.Getenv("STRAIT_BENCH_SLEEPS")); err == nil && n > 0 {
		return n
	}
	return 2000
}

// seedSleeps writes n running pipeline runs, each waiting on a one hour sleep
// that is its only step.
func seedSleeps(b *testing.B, ctx context.Context, db *testutil.TestDB, n int) {
	b.Helper()
	queries := store.New(db.Pool)
	project := testutil.ID("sleep-bench")
	require.NoError(b, queries.CreateProject(ctx, &domain.Project{ID: project, OrgID: testutil.ID("sleep-bench-org"), Name: "bench"}))
	wf := testutil.MustCreatePipeline(b, ctx, queries, &testutil.PipelineOpts{ProjectID: &project})
	step := &domain.PipelineStep{
		PipelineID: wf.ID, StepRef: "nap", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 3600,
	}
	require.NoError(b, queries.CreatePipelineStep(ctx, step))
	require.NoError(b, queries.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))
	snapshot, err := queries.GetOrCreatePipelineSnapshot(ctx, wf, []domain.PipelineStep{*step})
	require.NoError(b, err)

	// The temporary table lives on one connection.
	conn, err := db.Pool.Acquire(ctx)
	require.NoError(b, err)
	defer conn.Release()
	_, err = conn.Exec(ctx, `
		CREATE TEMP TABLE bench_sleep AS
		SELECT uuidv7() AS run_id, uuidv7() AS step_run_id FROM generate_series(1, `+strconv.Itoa(n)+`)`)
	require.NoError(b, err)
	defer func() { _, _ = conn.Exec(ctx, `DROP TABLE IF EXISTS bench_sleep`) }()
	_, err = conn.Exec(ctx, `
		INSERT INTO pipeline_runs (id, pipeline_id, project_id, status, pipeline_version, pipeline_snapshot_id, started_at)
		SELECT run_id, $1, $2, 'running', $3, $4, now() FROM bench_sleep`,
		wf.ID, project, wf.Version, snapshot.ID)
	require.NoError(b, err)
	_, err = conn.Exec(ctx, `
		INSERT INTO pipeline_step_runs (id, pipeline_run_id, pipeline_step_id, step_ref, status, started_at)
		SELECT step_run_id, run_id, $1, 'nap', 'waiting', now() FROM bench_sleep`, step.ID)
	require.NoError(b, err)
	_, err = conn.Exec(ctx, `
		INSERT INTO event_triggers (id, event_key, project_id, source_type, trigger_type,
			pipeline_run_id, pipeline_step_run_id, status, timeout_secs, requested_at, expires_at)
		SELECT 'slp:' || step_run_id, 'sleep:' || run_id || ':nap', $1, 'pipeline_step', 'sleep',
			run_id, step_run_id, 'waiting', 3600, now(), now() + interval '1 hour'
		FROM bench_sleep`, project)
	require.NoError(b, err)
}

// BenchmarkSleepDrain makes every sleep due at one moment and measures how long
// the engine takes to wake them all, and how late the wakes are.
func BenchmarkSleepDrain(b *testing.B) {
	n := sleepDrainCount()
	ctx := context.Background()
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(previous) })

	var drained time.Duration
	var p50, p99 float64
	for b.Loop() {
		b.StopTimer()
		db := cleanSchedulerBenchDB(b, ctx)
		seedSleeps(b, ctx, db, n)
		_, err := db.Pool.Exec(ctx, `ANALYZE`)
		require.NoError(b, err)
		drain := newSleepDrain(b, db)
		var due time.Time
		b.StartTimer()

		due = makeSleepsDue(b, ctx, db)
		start := time.Now()
		drain(ctx, func() bool {
			var open bool
			require.NoError(b, db.Pool.QueryRow(ctx,
				`SELECT EXISTS (SELECT 1 FROM pipeline_runs WHERE status = 'running')`).Scan(&open))
			return !open
		})
		drained += time.Since(start)

		b.StopTimer()
		require.NoError(b, db.Pool.QueryRow(ctx, `
			SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - $1) * 1000),
			       percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - $1) * 1000)
			FROM pipeline_step_runs WHERE status = 'completed'`, due).Scan(&p50, &p99))
		b.StartTimer()
	}
	b.ReportMetric(drained.Seconds()/float64(b.N), "drain-s")
	b.ReportMetric(float64(n*b.N)/drained.Seconds(), "wakes/s")
	b.ReportMetric(p50, "p50-wake-ms")
	b.ReportMetric(p99, "p99-wake-ms")
}

// BenchmarkSleepWake makes sleeps come due at a steady rate and measures how
// long after its due time each one's wake commits. STRAIT_BENCH_WAKE_RATE sets
// the sleeps due per second.
func BenchmarkSleepWake(b *testing.B) {
	const seconds = 10
	rate := 500
	if n, err := strconv.Atoi(os.Getenv("STRAIT_BENCH_WAKE_RATE")); err == nil && n > 0 {
		rate = n
	}
	ctx := context.Background()
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(previous) })

	var p50, p99, worst float64
	for b.Loop() {
		db := cleanSchedulerBenchDB(b, ctx)
		seedSleeps(b, ctx, db, rate*seconds)
		// A deferred trigger runs as its transaction commits, which is when the
		// wake takes effect.
		_, err := db.Pool.Exec(ctx, `
			CREATE TABLE bench_wake (run_id uuid, at timestamptz);
			CREATE FUNCTION bench_wake() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN INSERT INTO bench_wake VALUES (NEW.id, clock_timestamp()); RETURN NULL; END $$;
			CREATE CONSTRAINT TRIGGER bench_wake AFTER UPDATE ON runs
				DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.kind = 'pipeline' AND NEW.state = 'completed')
				EXECUTE FUNCTION bench_wake();
			ANALYZE`)
		require.NoError(b, err)
		drain := newSleepDrain(b, db)
		_, err = db.Pool.Exec(ctx, `
			WITH start AS (SELECT clock_timestamp() + interval '1 second' AS at),
			ranked AS (SELECT subject_id, row_number() OVER () AS n FROM timers WHERE kind = 'sleep'),
			moved AS (
				UPDATE timers t SET fire_at = start.at + ranked.n * (interval '1 second' / `+strconv.Itoa(rate)+`)
				  FROM ranked, start WHERE t.kind = 'sleep' AND t.subject_id = ranked.subject_id
				RETURNING t.subject_id, t.fire_at)
			UPDATE event_triggers e SET expires_at = moved.fire_at FROM moved WHERE e.id = moved.subject_id`)
		require.NoError(b, err)
		_, err = db.Pool.Exec(ctx, `SELECT pg_notify('strait_timers', '')`)
		require.NoError(b, err)

		drain(ctx, func() bool {
			var open bool
			require.NoError(b, db.Pool.QueryRow(ctx,
				`SELECT EXISTS (SELECT 1 FROM pipeline_runs WHERE status = 'running')`).Scan(&open))
			return !open
		})

		require.NoError(b, db.Pool.QueryRow(ctx, `
			WITH late AS (
				SELECT extract(epoch FROM w.at - e.expires_at) * 1000 AS ms
				  FROM bench_wake w JOIN event_triggers e ON e.pipeline_run_id = w.run_id)
			SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY ms),
			       percentile_cont(0.99) WITHIN GROUP (ORDER BY ms),
			       max(ms) FROM late`).Scan(&p50, &p99, &worst))
		_, err = db.Pool.Exec(ctx, `DROP TRIGGER bench_wake ON runs; DROP FUNCTION bench_wake(); DROP TABLE bench_wake`)
		require.NoError(b, err)
	}
	b.ReportMetric(p50, "p50-wake-ms")
	b.ReportMetric(p99, "p99-wake-ms")
	b.ReportMetric(worst, "max-wake-ms")
}
