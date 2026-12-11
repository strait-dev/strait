//go:build integration

package usage_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

// shardedCostPool is a pool of its own, as many connections as callers, so that the
// completions run on different backends and so count into different usage_daily shards.
func shardedCostPool(t *testing.T, conns int32) *pgxpool.Pool {
	t.Helper()
	config := testDB.Pool.Config()
	config.MaxConns = conns
	config.MinConns = conns
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// TestRunCostCountsOnShardedDailyRows pins that the completions of one project and day do not
// share one usage_daily row, and that the totals the reads return stay exact: every cost
// recorded in the ledger is counted once, however the rows are spread.
func TestRunCostCountsOnShardedDailyRows(t *testing.T) {
	ctx := context.Background()

	t.Run("completions of one project on one day are counted exactly once each", func(t *testing.T) {
		const completions, callers = 400, 48
		project := newProject()
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, 'sharded cost')`, project)
		require.NoError(t, err)
		recorder := usage.NewRunCostRecorder(usage.NewCostPGStore(shardedCostPool(t, callers)), nil, nil)

		runs := make(chan string, completions)
		for range completions {
			runs <- uuid.NewString()
		}
		close(runs)
		errs := make(chan error, completions)
		var wg conc.WaitGroup
		for range callers {
			wg.Go(func() {
				for run := range runs {
					errs <- recorder.RecordRunCost(ctx, project, run, false)
				}
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}

		var ledger, daily, rows int64
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT (SELECT COALESCE(SUM(compute_cost_microusd), 0) FROM billing_cost_events WHERE project_id = $1),
			       (SELECT COALESCE(SUM(amount), 0) FROM usage_daily WHERE project_id = $1 AND meter = 'compute_cost'),
			       (SELECT count(*) FROM usage_daily WHERE project_id = $1 AND meter = 'compute_cost')`,
			project).Scan(&ledger, &daily, &rows))
		assert.Equal(t, completions*usage.HTTPCostPerRunMicrousd, ledger, "every completion is in the ledger once")
		assert.Equal(t, ledger, daily, "usage_daily adds up to the ledger")
		assert.Greater(t, rows, int64(1), "completions on different connections count on different rows")
		assert.LessOrEqual(t, rows, int64(16), "a day and meter has at most one row per shard")

		pgStore := usage.PGStore{}
		today := usage.Day(time.Now())
		amounts, err := pgStore.Daily(ctx, testDB.Pool, project, today, today.AddDate(0, 0, 1))
		require.NoError(t, err)
		require.Len(t, amounts, 1, "the read API returns one total per day and meter, not one per shard")
		assert.Equal(t, usage.MeterComputeCost, amounts[0].Meter)
		assert.Equal(t, daily, amounts[0].Amount)
		used, err := pgStore.Used(ctx, testDB.Pool, project, usage.MeterComputeCost, today, today.AddDate(0, 0, 1))
		require.NoError(t, err)
		assert.Equal(t, daily, used)
	})

	t.Run("a cost recorded again counts nothing more and a token cost counts on its own meter", func(t *testing.T) {
		orgID, project := newOrgProject(t)
		costs := usage.NewCostPGStore(testDB.Pool)
		rec := &usage.CostRecord{
			ID: uuid.NewString(), OrgID: orgID, ProjectID: project, RunID: uuid.NewString(),
			PeriodDate: usage.Day(time.Now()), ComputeCostMicro: 20, UsageCostMicro: 7,
			CreatedAt: time.Now(), UpdatedAt: time.Now(),
		}
		key := "shards-" + uuid.NewString()
		for _, want := range []bool{true, false, false} {
			got, err := costs.RecordCostEvent(ctx, rec, key, "http")
			require.NoError(t, err)
			assert.Equal(t, want, got)
		}
		assert.Equal(t, int64(20), usedTotal(t, testDB.Pool, project, usage.MeterComputeCost))
		assert.Equal(t, int64(7), usedTotal(t, testDB.Pool, project, usage.MeterTokenCost))
	})

	t.Run("a meter that saturates stays at the largest total", func(t *testing.T) {
		project := newProject()
		scope, err := store.NewProjectScope(project)
		require.NoError(t, err)
		queries := store.New(testDB.Pool)
		const largest = int64(9223372036854775807)
		require.NoError(t, queries.AddUsageMeter(ctx, scope, domain.UsageMeterComputeCost, time.Now(), largest))
		require.NoError(t, queries.AddUsageMeter(ctx, scope, domain.UsageMeterComputeCost, time.Now(), 5))
		var amount int64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT amount FROM usage_daily WHERE project_id = $1 AND meter = 'compute_cost'`, project).Scan(&amount))
		assert.Equal(t, largest, amount)
	})
}
