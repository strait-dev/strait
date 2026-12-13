//go:build integration

package queue_test

import (
	"context"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"
)

// leaseRunner is the background half of the usage module. The benchmark runs it when the
// service has one, so the same file measures a build with and without leases.
type leaseRunner interface {
	RunLeases(ctx context.Context) error
}

// BenchmarkTriggerOneProject enqueues runs of one project from 64 callers at once. The
// lock-waiters metric is how many backends were waiting for a lock, sampled while the
// callers ran. The test database does not sync its log; STRAIT_BENCH_FSYNC=on makes it, so
// that locks held until commit cost what they do on a durable database.
func BenchmarkTriggerOneProject(b *testing.B) {
	if os.Getenv("STRAIT_BENCH_FSYNC") == "on" {
		for _, sql := range []string{`ALTER SYSTEM SET fsync = on`, `SELECT pg_reload_conf()`} {
			_, err := testDB.Pool.Exec(context.Background(), sql)
			require.NoError(b, err)
		}
	}
	for _, bench := range []struct{ name, limits string }{
		{name: "unlimited", limits: ""},
		{name: "limited", limits: `{"default":{"runs_per_month":1000000000,"runs_per_day":100000000}}`},
	} {
		b.Run(bench.name, func(b *testing.B) { benchmarkTrigger(b, bench.limits) })
	}
}

func benchmarkTrigger(b *testing.B, limits string) {
	b.Helper()
	const callers = 64
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(b, testDB.CleanTables(ctx))
	projectID := testutil.ID("trigger-bench-project")
	job := testutil.MustCreateJob(b, ctx, store.New(testDB.Pool), &testutil.JobOpts{ProjectID: &projectID})

	counter := &testutil.RoundTrips{ScopedOnly: true}
	cfg, err := pgxpool.ParseConfig(testDB.ConnStr)
	require.NoError(b, err)
	cfg.MaxConns = callers + 4
	cfg.MinConns = callers
	cfg.ConnConfig.Tracer = counter
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(b, err)
	b.Cleanup(pool.Close)

	parsed, err := usage.ParseLimits(limits)
	require.NoError(b, err)
	svc, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: pool, Limits: parsed})
	require.NoError(b, err)

	var background conc.WaitGroup
	defer background.Wait()
	runCtx, stopRunner := context.WithCancel(ctx)
	defer stopRunner()
	if runner, ok := any(svc).(leaseRunner); ok {
		background.Go(func() { _ = runner.RunLeases(runCtx) })
	}

	q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{
		TickInterval: 10 * time.Millisecond, ConsumerName: "trigger-bench-" + newID(),
		RunAdmission: queue.UsageRunAdmission(svc), RunCounter: queue.UsageRunCounter(svc),
	})
	enqueue := func(ctx context.Context) error {
		return q.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID, Priority: 1})
	}
	// Warm the connections, the route and the first lease before measuring.
	var warm conc.WaitGroup
	for range callers {
		warm.Go(func() { require.NoError(b, enqueue(ctx)) })
	}
	warm.Wait()
	time.Sleep(200 * time.Millisecond)

	var samples, waiting int64
	sampling, stopSampling := context.WithCancel(ctx)
	var sampler conc.WaitGroup
	sampler.Go(func() {
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-sampling.Done():
				return
			case <-ticker.C:
				var n int64
				if err := testDB.Pool.QueryRow(sampling, `
					SELECT count(*) FROM pg_stat_activity
					WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&n); err == nil {
					samples++
					waiting += n
				}
			}
		}
	})

	counted := counter.Scope(ctx)
	counter.Reset()
	b.SetParallelism(callers / runtime.GOMAXPROCS(0))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := enqueue(counted); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.StopTimer()
	stopSampling()
	sampler.Wait()

	counter.Report(b, b.N)
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "triggers/s")
	if samples > 0 {
		b.ReportMetric(float64(waiting)/float64(samples), "lock-waiters")
	}
}
