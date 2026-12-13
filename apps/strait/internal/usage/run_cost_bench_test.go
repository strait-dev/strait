//go:build integration

package usage_test

import (
	"context"
	"os"
	"sort"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"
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

// sampleWaits, when STRAIT_BENCH_WAITS=on, polls pg_stat_activity every 10 ms while the load
// runs and logs, at the end, what the active backends were waiting on and the statement they
// were in. A backend waiting for a row lock shows as Lock/transactionid or Lock/tuple, which is
// how a row every caller updates shows up. The returned function stops the sampler and prints.
func sampleWaits(b *testing.B, ctx context.Context) func() {
	b.Helper()
	if os.Getenv("STRAIT_BENCH_WAITS") != "on" {
		return func() {}
	}
	type key struct{ kind, event, query string }
	counts := map[key]int{}
	samples := 0
	done := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-tick.C:
			}
			rows, err := testDB.Pool.Query(ctx, `
				SELECT COALESCE(wait_event_type, 'cpu'), COALESCE(wait_event, '-'),
				       left(regexp_replace(query, '\s+', ' ', 'g'), 90)
				FROM pg_stat_activity
				WHERE datname = current_database() AND pid <> pg_backend_pid()
				  AND state = 'active' AND backend_type = 'client backend'`)
			if err != nil {
				continue
			}
			samples++
			for rows.Next() {
				var k key
				if rows.Scan(&k.kind, &k.event, &k.query) == nil {
					counts[k]++
				}
			}
			rows.Close()
			// What the backend a waiter waits for is doing: a holder that is idle in its
			// transaction is waiting for its client, one in commit for the log flush.
			held, err := testDB.Pool.Query(ctx, `
				SELECT h.state, COALESCE(h.wait_event_type, 'cpu'), COALESCE(h.wait_event, '-'),
				       left(regexp_replace(h.query, '\s+', ' ', 'g'), 60)
				FROM pg_stat_activity w
				CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) AS bp(pid)
				JOIN pg_stat_activity h ON h.pid = bp.pid
				WHERE w.datname = current_database() AND w.wait_event_type = 'Lock'`)
			if err != nil {
				continue
			}
			for held.Next() {
				var state string
				var k key
				if held.Scan(&state, &k.kind, &k.event, &k.query) == nil {
					k.kind = "held:" + state + ":" + k.kind
					counts[k]++
				}
			}
			held.Close()
		}
	}()
	return func() {
		close(done)
		<-finished
		type entry struct {
			key

			n int
		}
		all := make([]entry, 0, len(counts))
		for k, n := range counts {
			all = append(all, entry{k, n})
		}
		sort.Slice(all, func(i, j int) bool { return all[i].n > all[j].n })
		b.Logf("active backends per sample, by wait and statement (%d samples)", samples)
		for i, e := range all {
			if i == 12 {
				break
			}
			b.Logf("%6.2f  %s/%s  %s", float64(e.n)/float64(max(samples, 1)), e.kind, e.event, e.query)
		}
	}
}

func benchmarkRunCost(b *testing.B, budget bool) {
	b.Helper()
	callers := 64
	if n, err := strconv.Atoi(os.Getenv("STRAIT_BENCH_CALLERS")); err == nil && n > 0 {
		callers = n
	}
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
		// The first claim of a project with a budget seeds the counter of the budget, and from
		// then on every cost is counted into it. A budget without a counter is summed from the
		// ledger at every cost, which is not what a deployment runs.
		_, err = testDB.Pool.Exec(ctx, `
			SELECT seed_cost_budget_counter(b.id, date_trunc('month', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC',
			       (date_trunc('month', now() AT TIME ZONE 'UTC') + interval '1 month') AT TIME ZONE 'UTC', '')
			FROM cost_budgets b WHERE b.project_id = $1`, project)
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
	config.MaxConns = int32(callers + 8) //nolint:gosec // a benchmark's caller count is small
	config.MinConns = int32(callers)     //nolint:gosec // a benchmark's caller count is small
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
	stopWaits := sampleWaits(b, ctx)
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
	stopWaits()
	counter.Report(b, b.N)
	b.ReportMetric(float64(b.N)/elapsed.Seconds(), "costs/s")
	b.ReportMetric(float64(failed.Load())/float64(b.N), "errors/op")
}
