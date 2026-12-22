//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func owedRows(t *testing.T, ctx context.Context, runID string) (n int, workerMode bool) {
	t.Helper()
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*), COALESCE(bool_or(worker_mode), false) FROM run_cost_owed WHERE run_id = $1`, runID).Scan(&n, &workerMode))
	return n, workerMode
}

// budgetProject gives the project a day budget, so that the cost of its runs is left to the
// recorder, which applies the budget.
func budgetProject(t *testing.T, ctx context.Context, q *store.Queries, projectID string) {
	t.Helper()
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	_, err = q.UpsertCostBudget(ctx, scope, domain.CostBudget{
		ProjectID: projectID, Scope: domain.CostBudgetProject, Period: domain.CostPeriodDay,
		LimitMicroUSD: 1_000_000, OnBreach: domain.CostBudgetWarn,
	})
	require.NoError(t, err)
}

type costBooks struct {
	Ledger int
	Daily  int64
	Owed   int
}

func readCostBooks(t *testing.T, ctx context.Context, runID, projectID string) costBooks {
	t.Helper()
	var b costBooks
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM billing_cost_events WHERE run_id = $1)::int,
		       (SELECT COALESCE(SUM(amount), 0) FROM usage_daily WHERE project_id = $2 AND meter = 'compute_cost')::bigint,
		       (SELECT count(*) FROM run_cost_owed WHERE run_id = $1)::int`, runID, projectID).Scan(&b.Ledger, &b.Daily, &b.Owed))
	return b
}

func TestRunCostOwed(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("USE-056 a move that ends a run under a budget writes the debt in the same statement", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-owed-move")
		budgetProject(t, ctx, q, project)
		http, httpClaim := batchRun(t, ctx, q, project)
		worker, workerClaim := batchRun(t, ctx, q, project)
		require.NoError(t, execSQL(ctx, `UPDATE runs SET dispatch_mode = 'worker' WHERE id = $1`, worker.ID))
		retried, retriedClaim := batchRun(t, ctx, q, project)
		refused, refusedClaim := batchRun(t, ctx, q, project)
		require.NoError(t, q.UpdateRunStatus(ctx, refused.ID, domain.RunStateRunning, domain.RunStateCanceled, nil))
		require.NoError(t, execSQL(ctx, `DELETE FROM run_cost_owed WHERE run_id = $1`, refused.ID))

		requeue := completion(retried, retriedClaim)
		requeue.To, requeue.Fields = domain.RunStateQueued, store.RunFields{Attempt: store.WriteValue(2)}
		results, err := q.MoveRuns(ctx, []store.RunMove{
			completion(http, httpClaim), completion(worker, workerClaim), requeue, completion(refused, refusedClaim),
		})
		require.NoError(t, err)
		require.ErrorIs(t, results[3], store.ErrRunConflict)

		n, workerMode := owedRows(t, ctx, http.ID)
		assert.Equal(t, 1, n)
		assert.False(t, workerMode)
		n, workerMode = owedRows(t, ctx, worker.ID)
		assert.Equal(t, 1, n)
		assert.True(t, workerMode, "the worker rate is kept with the debt")
		n, _ = owedRows(t, ctx, retried.ID)
		assert.Zero(t, n, "a move that does not end the run writes no debt")
		n, _ = owedRows(t, ctx, refused.ID)
		assert.Zero(t, n, "a refused move leaves no debt")
	})

	t.Run("USE-056 recording the cost settles the debt and a repeat leaves none", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-owed-settle")
		budgetProject(t, ctx, q, project)
		run, claim := batchRun(t, ctx, q, project)
		results, err := q.MoveRuns(ctx, []store.RunMove{completion(run, claim)})
		require.NoError(t, err)
		require.NoError(t, results[0])
		scope, err := store.NewProjectScope(project)
		require.NoError(t, err)
		charge := domain.CostCharge{
			Key: store.RunCostKey(run.ID), RunID: run.ID, ExecutionMode: "http", AmountMicroUSD: 20, At: time.Now(),
		}

		recorded, err := q.SettleCost(ctx, scope, charge)
		require.NoError(t, err)
		assert.True(t, recorded)
		n, _ := owedRows(t, ctx, run.ID)
		assert.Zero(t, n, "the debt goes with the ledger row")

		require.NoError(t, execSQL(ctx, `INSERT INTO run_cost_owed (run_id, project_id, worker_mode) VALUES ($1, $2, false)`, run.ID, project))
		recorded, err = q.SettleCost(ctx, scope, charge)
		require.NoError(t, err)
		assert.False(t, recorded, "the ledger row is there already")
		n, _ = owedRows(t, ctx, run.ID)
		assert.Zero(t, n, "a debt whose cost was recorded is cleared")
	})

	t.Run("USE-056 a ledger row for another key leaves the debt", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-owed-other")
		budgetProject(t, ctx, q, project)
		run, claim := batchRun(t, ctx, q, project)
		_, err := q.MoveRuns(ctx, []store.RunMove{completion(run, claim)})
		require.NoError(t, err)
		scope, err := store.NewProjectScope(project)
		require.NoError(t, err)

		_, err = q.SettleCost(ctx, scope, domain.CostCharge{
			Key: "reported:" + run.ID, RunID: run.ID, ExecutionMode: "http", AmountMicroUSD: 5, At: time.Now(),
		})
		require.NoError(t, err)

		n, _ := owedRows(t, ctx, run.ID)
		assert.Equal(t, 1, n)
	})

	t.Run("USE-057 a run no budget applies to has its cost written by the move that finishes it", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-inline-cost")
		a, aClaim := batchRun(t, ctx, q, project)
		b, bClaim := batchRun(t, ctx, q, project)
		w, wClaim := batchRun(t, ctx, q, project)
		require.NoError(t, execSQL(ctx, `UPDATE runs SET dispatch_mode = 'worker' WHERE id = $1`, w.ID))
		moves := []store.RunMove{completion(a, aClaim), completion(b, bClaim), completion(w, wClaim)}
		for i := range moves {
			moves[i].Charge = &store.RunCharge{}
		}

		results, err := q.MoveRuns(ctx, moves)

		require.NoError(t, err)
		for i, result := range results {
			require.NoError(t, result, i)
			assert.True(t, moves[i].Charge.Settled, "move %d wrote its cost", i)
		}
		assert.Equal(t, costBooks{Ledger: 1, Daily: 2*domain.HTTPRunCostMicroUSD + domain.WorkerRunCostMicroUSD},
			readCostBooks(t, ctx, a.ID, project), "one meter row holds the three runs")
		assert.Equal(t, 1, readCostBooks(t, ctx, b.ID, project).Ledger)
		var mode, org string
		var amount int64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT dispatch_mode, org_id, compute_cost_microusd FROM billing_cost_events WHERE run_id = $1`, w.ID).
			Scan(&mode, &org, &amount))
		assert.Equal(t, "worker", mode)
		assert.EqualValues(t, domain.WorkerRunCostMicroUSD, amount)
		var key string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT idempotency_key FROM billing_cost_events WHERE run_id = $1`, a.ID).Scan(&key))
		assert.Equal(t, store.RunCostKey(a.ID), key, "the recorder's key, so a recorder that runs anyway writes nothing twice")
	})

	t.Run("USE-057 a run under a budget or a reservation leaves the debt", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-inline-debt")
		reserved, reservedClaim := batchRun(t, ctx, q, project)
		require.NoError(t, execSQL(ctx,
			`INSERT INTO cost_reservations (run_id, project_id, job_id, claim_generation, amount_microusd)
			 SELECT id, project_id, definition_id, ready_generation, 20 FROM runs WHERE id = $1`, reserved.ID))
		move := completion(reserved, reservedClaim)
		move.Charge = &store.RunCharge{}

		_, err := q.MoveRuns(ctx, []store.RunMove{move})

		require.NoError(t, err)
		assert.False(t, move.Charge.Settled)
		assert.Equal(t, costBooks{Owed: 1}, readCostBooks(t, ctx, reserved.ID, project))

		mustClean(t, ctx)
		budgeted := testutil.ID("project-inline-budgeted")
		budgetProject(t, ctx, q, budgeted)
		run, claim := batchRun(t, ctx, q, budgeted)
		move = completion(run, claim)
		move.Charge = &store.RunCharge{}
		_, err = q.MoveRuns(ctx, []store.RunMove{move})
		require.NoError(t, err)
		assert.False(t, move.Charge.Settled)
		assert.Equal(t, costBooks{Owed: 1}, readCostBooks(t, ctx, run.ID, budgeted), "a budget is applied by the recorder")
	})

	t.Run("USE-057 a cost the ledger already holds is not written again", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-inline-repeat")
		run, claim := batchRun(t, ctx, q, project)
		require.NoError(t, execSQL(ctx,
			`INSERT INTO billing_cost_events (idempotency_key, org_id, project_id, period_date, dispatch_mode, compute_cost_microusd, run_id)
			 VALUES ($1, '', $2, CURRENT_DATE, 'http', 20, $3)`, store.RunCostKey(run.ID), project, run.ID))
		move := completion(run, claim)
		move.Charge = &store.RunCharge{}

		_, err := q.MoveRuns(ctx, []store.RunMove{move})

		require.NoError(t, err)
		assert.False(t, move.Charge.Settled)
		assert.Equal(t, 1, readCostBooks(t, ctx, run.ID, project).Ledger)
		assert.Equal(t, int64(0), readCostBooks(t, ctx, run.ID, project).Daily, "no second meter amount")
	})

	t.Run("USE-056 the sweep lists the debts older than the grace, oldest first", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-owed-list")
		budgetProject(t, ctx, q, project)
		old, oldClaim := batchRun(t, ctx, q, project)
		fresh, freshClaim := batchRun(t, ctx, q, project)
		require.NoError(t, execSQL(ctx, `UPDATE runs SET dispatch_mode = 'worker' WHERE id = $1`, old.ID))
		_, err := q.MoveRuns(ctx, []store.RunMove{completion(old, oldClaim), completion(fresh, freshClaim)})
		require.NoError(t, err)
		require.NoError(t, execSQL(ctx, `UPDATE run_cost_owed SET owed_at = now() - interval '5 minutes' WHERE run_id = $1`, old.ID))

		owed, err := q.ListOwedRunCosts(ctx, store.NewSystemScope("test"), time.Minute, store.OwedRunCost{}, 10)

		require.NoError(t, err)
		require.Len(t, owed, 1)
		assert.Equal(t, store.OwedRunCost{ProjectID: project, RunID: old.ID, WorkerMode: true, OwedAt: owed[0].OwedAt}, owed[0])
	})

	t.Run("USE-208 pages of debts name each debt once, also those owed at the same moment", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-owed-pages")
		budgetProject(t, ctx, q, project)
		want := map[string]bool{}
		for range 5 {
			run, claim := batchRun(t, ctx, q, project)
			_, err := q.MoveRuns(ctx, []store.RunMove{completion(run, claim)})
			require.NoError(t, err)
			want[run.ID] = true
		}
		require.NoError(t, execSQL(ctx, `UPDATE run_cost_owed SET owed_at = date_trunc('day', now()) - interval '1 day'`))

		got := map[string]bool{}
		var after store.OwedRunCost
		for {
			page, err := q.ListOwedRunCosts(ctx, store.NewSystemScope("test"), time.Minute, after, 2)
			require.NoError(t, err)
			for _, debt := range page {
				assert.False(t, got[debt.RunID], "a debt is listed twice")
				got[debt.RunID] = true
				after = debt
			}
			if len(page) < 2 {
				break
			}
		}
		assert.Equal(t, want, got)
	})
}

func execSQL(ctx context.Context, query string, args ...any) error {
	_, err := testDB.Pool.Exec(ctx, query, args...)
	return err
}
