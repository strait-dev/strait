//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func owedRows(t *testing.T, ctx context.Context, runID string) (n int, workerMode bool) {
	t.Helper()
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*), COALESCE(bool_or(worker_mode), false) FROM run_cost_owed WHERE run_id = $1`, runID).Scan(&n, &workerMode))
	return n, workerMode
}

func TestRunCostOwed(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("USE-056 a move that owes a cost writes the debt in the same statement", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-owed-move")
		http, httpClaim := batchRun(t, ctx, q, project)
		worker, workerClaim := batchRun(t, ctx, q, project)
		free, freeClaim := batchRun(t, ctx, q, project)
		refused, refusedClaim := batchRun(t, ctx, q, project)
		require.NoError(t, q.UpdateRunStatus(ctx, refused.ID, domain.RunStateRunning, domain.RunStateCanceled, nil))

		moves := []store.RunMove{
			completion(http, httpClaim), completion(worker, workerClaim),
			completion(free, freeClaim), completion(refused, refusedClaim),
		}
		moves[0].CostOwed = &store.RunCostOwed{}
		moves[1].CostOwed = &store.RunCostOwed{WorkerMode: true}
		moves[3].CostOwed = &store.RunCostOwed{}
		results, err := q.MoveRuns(ctx, moves)
		require.NoError(t, err)
		require.ErrorIs(t, results[3], store.ErrRunConflict)

		n, workerMode := owedRows(t, ctx, http.ID)
		assert.Equal(t, 1, n)
		assert.False(t, workerMode)
		n, workerMode = owedRows(t, ctx, worker.ID)
		assert.Equal(t, 1, n)
		assert.True(t, workerMode, "the worker rate is kept with the debt")
		n, _ = owedRows(t, ctx, free.ID)
		assert.Zero(t, n, "a move that owes nothing writes no debt")
		n, _ = owedRows(t, ctx, refused.ID)
		assert.Zero(t, n, "a refused move leaves no debt")
	})

	t.Run("USE-056 recording the cost settles the debt and a repeat leaves none", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-owed-settle")
		run, claim := batchRun(t, ctx, q, project)
		move := completion(run, claim)
		move.CostOwed = &store.RunCostOwed{}
		results, err := q.MoveRuns(ctx, []store.RunMove{move})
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
		run, claim := batchRun(t, ctx, q, project)
		move := completion(run, claim)
		move.CostOwed = &store.RunCostOwed{}
		_, err := q.MoveRuns(ctx, []store.RunMove{move})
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

	t.Run("USE-056 the sweep lists the debts older than the grace, oldest first", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-owed-list")
		old, oldClaim := batchRun(t, ctx, q, project)
		fresh, freshClaim := batchRun(t, ctx, q, project)
		for _, run := range []struct {
			run   *domain.JobRun
			claim int64
		}{{old, oldClaim}, {fresh, freshClaim}} {
			move := completion(run.run, run.claim)
			move.CostOwed = &store.RunCostOwed{WorkerMode: run.run == old}
			_, err := q.MoveRuns(ctx, []store.RunMove{move})
			require.NoError(t, err)
		}
		require.NoError(t, execSQL(ctx, `UPDATE run_cost_owed SET owed_at = now() - interval '5 minutes' WHERE run_id = $1`, old.ID))

		owed, err := q.ListOwedRunCosts(ctx, store.NewSystemScope("test"), time.Minute, 10)

		require.NoError(t, err)
		assert.Equal(t, []store.OwedRunCost{{ProjectID: project, RunID: old.ID, WorkerMode: true}}, owed)
	})
}

func execSQL(ctx context.Context, query string, args ...any) error {
	_, err := testDB.Pool.Exec(ctx, query, args...)
	return err
}
