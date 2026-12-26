//go:build integration

package queue_test

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// runsAtFirstAnalyze is a little over the 50 changed rows before which autovacuum never analyzes a
// table, so it is the smallest table whose statistics a plan can be made from.
const runsAtFirstAnalyze = 60

// runScan is a plan node that reads runs or run_attempts, with the line below it, which is the
// index condition of an index scan that has one.
var (
	runScan    = regexp.MustCompile(`((?:Seq|Bitmap Heap|Index|Index Only) Scan(?: using \w+)?) on (?:runs|run_attempts)\b.*\n.*`)
	lookupByID = regexp.MustCompile(`^Index (?:Only )?Scan using (?:runs_pkey|run_attempts_run_attempt_key) on .*\n\s+Index Cond: \(+(?:id|run_id) = `)
	heapByID   = regexp.MustCompile(`^Bitmap Heap Scan on .*\n\s+Recheck Cond: \(+(?:id|run_id) = `)
)

// readsByOtherThanID returns the nodes of plan that read runs or run_attempts and do not look a run
// up by its id: a scan of the table, of an index that does not start with the id, or of all of the
// one that does, which is how a merge or hash join reads it.
func readsByOtherThanID(plan string) []string {
	return slices.DeleteFunc(runScan.FindAllString(plan, -1), func(node string) bool {
		return lookupByID.MatchString(node) || heapByID.MatchString(node)
	})
}

// Postgres keeps the plan of a prepared statement until its tables are analyzed again. So the plan
// a connection makes on a new database, for tables of a page or two, is the one it runs while they
// grow: it has to reach a run by its id even where reading the whole table would be cheaper. The
// test asks for the generic plan of each statement the executor sends for a run, on connections
// set up as those of the dispatch pool.
func TestDispatchFindsRunsByIDWhenPlannedOnASmallDatabase(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	tracer := &roundTripTracer{}
	poolConfig, err := store.NewClassPoolConfig(
		&config.Config{DatabaseURL: testDB.ConnStr},
		store.PoolSpec{Class: store.PoolDispatch, MaxConns: 4})
	require.NoError(t, err)
	poolConfig.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	require.NoError(t, err)
	defer pool.Close()

	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, mustStore(t), testutil.ID("project-small-plan"))
	pq := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{
		TickInterval: time.Hour, ConsumerName: "small-plan-" + newID(), ReceiveWindow: 100,
	})
	require.NoError(t, pq.PrepareRouteForJob(ctx, job))
	for range runsAtFirstAnalyze {
		require.NoError(t, pq.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}))
	}
	require.NoError(t, pq.ForceTick(ctx, "http"))

	// The runs go through the statements, so the test plans what the executor really sends.
	tracer.reset()
	claimed, err := pq.DequeueN(ctx, runsAtFirstAnalyze)
	require.NoError(t, err)
	require.Len(t, claimed, runsAtFirstAnalyze)
	run := &claimed[0]
	st := store.New(pool)
	scope, err := store.NewProjectScope(run.ProjectID)
	require.NoError(t, err)
	for _, send := range []func() error{
		func() error {
			_, err := st.RecordCallSent(ctx, scope, run.ID, run.ClaimGeneration, store.CallPrimary)
			return err
		},
		func() error { return st.WithdrawCall(ctx, scope, run.ID, run.ClaimGeneration, store.CallFallback) },
		func() error {
			results, err := st.MoveRuns(ctx, []store.RunMove{{
				RunID: run.ID, From: domain.RunStateRunning, To: domain.RunStateCompleted, Claim: run.ClaimGeneration,
			}})
			return errorOf(results, err)
		},
	} {
		require.NoError(t, send())
	}
	queries, batches := tracer.seen()
	statements := slices.DeleteFunc(slices.Concat(append(batches, queries)...), func(sql string) bool {
		return !regexp.MustCompile(`\b(runs|run_attempts)\b`).MatchString(sql)
	})

	t.Run("DB-103 a statement is planned once, whatever arrays it is given", func(t *testing.T) {
		var planned, kept int64
		for _, conn := range pool.AcquireAllIdle(ctx) {
			var custom, generic int64
			require.NoError(t, conn.QueryRow(ctx, `
				SELECT COALESCE(sum(custom_plans), 0), COALESCE(sum(generic_plans), 0)
				FROM pg_prepared_statements`).Scan(&custom, &generic))
			planned, kept = planned+custom, kept+generic
			conn.Release()
		}
		assert.Zero(t, planned, "executions that were planned for their own arguments")
		assert.Positive(t, kept)
	})

	for _, tc := range []struct{ name, statistics string }{
		{"DB-102 tables that were never analyzed", `SELECT 1`},
		{"DB-102 tables analyzed while they hold a few rows", `ANALYZE runs, run_attempts, run_slots, jobs`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := testDB.Pool.Exec(ctx, tc.statistics)
			require.NoError(t, err)
			planned := ""
			for _, sql := range statements {
				plan := genericPlan(t, ctx, pool, sql)
				planned += sql
				assert.Empty(t, readsByOtherThanID(plan), "%s\n%s", sql, plan)
			}
			for _, marker := range []string{"UPDATE runs r SET", "(r.state = 'queued') IS TRUE\n\t  AND NOT EXISTS", "SET target = COALESCE", "SET target = NULL", "run_charged AS"} {
				assert.Contains(t, planned, marker, "a statement of the run path was not planned")
			}
		})
	}
}

func errorOf(results []error, err error) error {
	for _, result := range results {
		if err == nil {
			err = result
		}
	}
	return err
}

// genericPlan is the plan Postgres keeps for a prepared statement, made now and after the statements
// that run before it in its transaction.
func genericPlan(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string, before ...string) string {
	t.Helper()
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	script := strings.Join(append(before, "EXPLAIN (GENERIC_PLAN, COSTS OFF) "+sql), "; ")
	results, err := conn.Conn().PgConn().Exec(ctx, script).ReadAll()
	require.NoError(t, err, sql)
	var plan strings.Builder
	for _, row := range results[len(results)-1].Rows {
		plan.Write(row[0])
		plan.WriteByte('\n')
	}
	return plan.String()
}
