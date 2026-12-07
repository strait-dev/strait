//go:build integration

package scheduler

import (
	"context"
	"log/slog"
	"os"
	"strconv"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/require"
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
	wf := testutil.MustCreateWorkflow(b, ctx, queries, &testutil.WorkflowOpts{ProjectID: &project})
	step := &domain.WorkflowStep{
		WorkflowID: wf.ID, StepRef: "nap", StepType: domain.WorkflowStepTypeSleep, SleepDurationSecs: 3600,
	}
	require.NoError(b, queries.CreateWorkflowStep(ctx, step))
	require.NoError(b, queries.CreateWorkflowVersionSnapshot(ctx, wf.ID, wf.Version))
	snapshot, err := queries.GetOrCreateWorkflowSnapshot(ctx, wf, []domain.WorkflowStep{*step})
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
		INSERT INTO workflow_runs (id, workflow_id, project_id, status, workflow_version, workflow_snapshot_id, started_at)
		SELECT run_id, $1, $2, 'running', $3, $4, now() FROM bench_sleep`,
		wf.ID, project, wf.Version, snapshot.ID)
	require.NoError(b, err)
	_, err = conn.Exec(ctx, `
		INSERT INTO workflow_step_runs (id, workflow_run_id, workflow_step_id, step_ref, status, started_at)
		SELECT step_run_id, run_id, $1, 'nap', 'waiting', now() FROM bench_sleep`, step.ID)
	require.NoError(b, err)
	_, err = conn.Exec(ctx, `
		INSERT INTO event_triggers (id, event_key, project_id, source_type, trigger_type,
			workflow_run_id, workflow_step_run_id, status, timeout_secs, requested_at, expires_at)
		SELECT 'slp:' || step_run_id, 'sleep:' || run_id || ':nap', $1, 'workflow_step', 'sleep',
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
				`SELECT EXISTS (SELECT 1 FROM workflow_runs WHERE status = 'running')`).Scan(&open))
			return !open
		})
		drained += time.Since(start)

		b.StopTimer()
		require.NoError(b, db.Pool.QueryRow(ctx, `
			SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - $1) * 1000),
			       percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - $1) * 1000)
			FROM workflow_step_runs WHERE status = 'completed'`, due).Scan(&p50, &p99))
		b.StartTimer()
	}
	b.ReportMetric(drained.Seconds()/float64(b.N), "drain-s")
	b.ReportMetric(float64(n*b.N)/drained.Seconds(), "wakes/s")
	b.ReportMetric(p50, "p50-wake-ms")
	b.ReportMetric(p99, "p99-wake-ms")
}
