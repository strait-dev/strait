//go:build integration

package usage_test

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"
)

// BenchmarkRunCost records the cost of finished runs of one project from 64 callers, as the
// application role behind the scoped pool, the way a deployment runs. Every completion of a
// project writes the same usage_daily rows, so this is the benchmark of that row. rt/op,
// stmt/op and set_config/op count what one recorded cost sends to the server; costs/s is
// completions recorded per second. STRAIT_BENCH_FSYNC=on makes the test database sync its
// log, so that locks held until commit cost what they do on a durable database.
func BenchmarkRunCost(b *testing.B) {
	for _, bench := range []struct {
		name   string
		budget bool
	}{{name: "nobudget"}, {name: "budget", budget: true}} {
		b.Run(bench.name, func(b *testing.B) { benchmarkRunCost(b, bench.budget) })
	}
}

func benchmarkRunCost(b *testing.B, budget bool) {
	const callers = 64
	ctx := context.Background()
	if os.Getenv("STRAIT_BENCH_FSYNC") == "on" {
		for _, sql := range []string{`ALTER SYSTEM SET fsync = on`, `SELECT pg_reload_conf()`} {
			_, err := testDB.Pool.Exec(ctx, sql)
			require.NoError(b, err)
		}
	}
	project := newProject()
	_, err := testDB.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, 'run cost bench')`, project)
	require.NoError(b, err)
	if budget {
		scope, err := store.NewProjectScope(project)
		require.NoError(b, err)
		budgets := usage.NewBudgets(usage.NewPGBudgetStore(store.New(testDB.Pool)), nil)
		_, err = budgets.SetProjectBudget(ctx, scope, domain.CostBudget{
			Scope: domain.CostBudgetProject, Period: domain.CostPeriodMonth,
			LimitMicroUSD: 1 << 50, OnBreach: domain.CostBudgetBlock,
		})
		require.NoError(b, err)
	}

	counter := &testutil.RoundTrips{ScopedOnly: true}
	traced, err := testDB.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(traced.Close)
	config := traced.Config()
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE strait_app")
		return err
	}
	config.MaxConns = callers + 8
	config.MinConns = callers
	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	recorder := usage.NewRunCostRecorder(usage.NewCostPGStore(store.NewScopedPool(pool, pool, false)), nil, nil)

	var failed atomic.Int64
	record := func(ctx context.Context) {
		if err := recorder.RecordRunCost(ctx, project, uuid.NewString(), false); err != nil {
			failed.Add(1)
		}
	}
	var warm conc.WaitGroup
	for range callers {
		warm.Go(func() { record(ctx) })
	}
	warm.Wait()
	failed.Store(0)

	counted := counter.Scope(ctx)
	counter.Reset()
	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()
	var next atomic.Int64
	var workers conc.WaitGroup
	for range callers {
		workers.Go(func() {
			for next.Add(1) <= int64(b.N) {
				record(counted)
			}
		})
	}
	workers.Wait()
	elapsed := time.Since(start)
	b.StopTimer()
	counter.Report(b, b.N)
	b.ReportMetric(float64(b.N)/elapsed.Seconds(), "costs/s")
	b.ReportMetric(float64(failed.Load())/float64(b.N), "errors/op")
}
