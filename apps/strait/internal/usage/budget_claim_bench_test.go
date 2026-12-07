//go:build integration

package usage_test

import (
	"context"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"
)

// benchClaimers is how many claims run at once in BenchmarkBudgetClaim.
const benchClaimers = 8

// budgetBenchFixture is one organization with a month budget on the organization and on a
// project, and a cost ledger already holding the project's spend of the month.
type budgetBenchFixture struct {
	project string
	job     *domain.Job
	runs    []string
}

var (
	budgetBenchMu       sync.Mutex
	budgetBenchFixtures = map[int]*budgetBenchFixture{}
)

// budgetBenchRows is the ledger sizes to measure. STRAIT_BENCH_LEDGER_ROWS overrides them
// with a comma separated list.
func budgetBenchRows(b *testing.B) []int {
	b.Helper()
	raw := os.Getenv("STRAIT_BENCH_LEDGER_ROWS")
	if raw == "" {
		return []int{10_000}
	}
	var sizes []int
	for _, part := range strings.Split(raw, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		require.NoError(b, err)
		sizes = append(sizes, n)
	}
	return sizes
}

// seedBudgetBench builds the fixture once for each size: a benchmark function runs several
// times in one process, and seeding millions of rows takes minutes.
func seedBudgetBench(b *testing.B, rows int) *budgetBenchFixture {
	b.Helper()
	budgetBenchMu.Lock()
	defer budgetBenchMu.Unlock()
	if f, ok := budgetBenchFixtures[rows]; ok {
		return f
	}
	ctx := context.Background()
	org, project := "org-bench-"+strconv.Itoa(rows), newProject()
	exec := func(sql string, args ...any) {
		_, err := testDB.Pool.Exec(ctx, sql, args...)
		require.NoError(b, err)
	}
	exec(`INSERT INTO organizations (external_ref) VALUES ($1)`, org)
	exec(`INSERT INTO projects (id, org_id, name) VALUES ($1, org_id_of($2), 'bench')`, project, org)
	job := testutil.MustCreateJob(b, ctx, store.New(testDB.Pool), &testutil.JobOpts{ProjectID: &project})

	exec(`
		INSERT INTO billing_cost_events (idempotency_key, org_id, project_id, period_date, execution_mode,
		                                 compute_cost_microusd, created_at, run_id, job_id)
		SELECT 'bench:' || $1::text || ':' || g, $2, $1::uuid, (now() AT TIME ZONE 'UTC')::date, 'http', 1,
		       date_trunc('month', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
		           + (g % 1000) * interval '1 millisecond',
		       uuidv7(), $3::uuid
		FROM generate_series(1, $4::int) g`, project, org, job.ID, rows)
	exec(`ANALYZE billing_cost_events`)

	budgets := usage.NewBudgets(usage.NewPGBudgetStore(store.New(testDB.Pool)), nil)
	scope, err := store.NewProjectScope(project)
	require.NoError(b, err)
	orgScope, err := store.NewOrgScope(org)
	require.NoError(b, err)
	const roomy = int64(1) << 60
	_, err = budgets.SetProjectBudget(ctx, scope, domain.CostBudget{
		Period: domain.CostPeriodMonth, LimitMicroUSD: roomy, OnBreach: domain.CostBudgetBlock,
	})
	require.NoError(b, err)
	_, err = budgets.SetOrgBudget(ctx, orgScope, domain.CostBudget{
		Period: domain.CostPeriodMonth, LimitMicroUSD: roomy, OnBreach: domain.CostBudgetBlock,
	})
	require.NoError(b, err)

	status := domain.RunStateRunning
	f := &budgetBenchFixture{project: project, job: job}
	for range 512 {
		run := testutil.MustCreateRun(b, ctx, store.New(testDB.Pool), job, &testutil.RunOpts{Status: &status})
		f.runs = append(f.runs, run.ID)
	}
	budgetBenchFixtures[rows] = f
	return f
}

// BenchmarkBudgetClaim is the budget check of a claim, with 8 claims at once against one
// organization and one project budget. p50-ms and p99-ms are per claim.
func BenchmarkBudgetClaim(b *testing.B) {
	for _, rows := range budgetBenchRows(b) {
		b.Run("ledger="+strconv.Itoa(rows), func(b *testing.B) {
			ctx := context.Background()
			f := seedBudgetBench(b, rows)

			counter := &testutil.RoundTrips{ScopedOnly: true}
			cfg, err := pgxpool.ParseConfig(testDB.ConnStr)
			require.NoError(b, err)
			cfg.MaxConns = benchClaimers + 2
			cfg.ConnConfig.Tracer = counter
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			require.NoError(b, err)
			b.Cleanup(pool.Close)
			budgets := usage.NewBudgets(usage.NewPGBudgetStore(store.New(pool)), nil)

			var generation int64
			require.NoError(b, testDB.Pool.QueryRow(ctx,
				`SELECT ready_generation FROM runs WHERE id = $1`, f.runs[0]).Scan(&generation))
			claim := func(ctx context.Context, i int) error {
				return budgets.Admit(ctx, usage.RunClaim{
					ProjectID: f.project, JobID: f.job.ID, RunID: f.runs[i%len(f.runs)],
					Generation: generation, State: domain.RunStateRunning,
				})
			}
			// The first claim of a window may have to build the budget's counters.
			require.NoError(b, claim(ctx, 0))

			var (
				mu        sync.Mutex
				latencies []time.Duration
				next      int
			)
			counted := counter.Scope(ctx)
			counter.Reset()
			b.SetParallelism(max(1, benchClaimers/runtime.GOMAXPROCS(0)))
			b.ResetTimer()
			var wg conc.WaitGroup
			wg.Go(func() {
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						mu.Lock()
						next++
						i := next
						mu.Unlock()
						start := time.Now()
						if err := claim(counted, i); err != nil {
							b.Error(err)
							return
						}
						took := time.Since(start)
						mu.Lock()
						latencies = append(latencies, took)
						mu.Unlock()
					}
				})
			})
			wg.Wait()
			b.StopTimer()

			slices.Sort(latencies)
			quantile := func(q float64) float64 {
				return float64(latencies[int(q*float64(len(latencies)-1))].Microseconds()) / 1000
			}
			if len(latencies) > 0 {
				b.ReportMetric(quantile(0.5), "p50-ms")
				b.ReportMetric(quantile(0.99), "p99-ms")
			}
			counter.Report(b, b.N)
		})
	}
}
