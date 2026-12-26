//go:build integration

package usage_test

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"
)

func TestRunCostRecorderSweepOwed(t *testing.T) {
	ctx := t.Context()
	q := store.New(testDB.Pool)

	// finished leaves a run that finished with its cost owed for longer than the grace.
	finished := func(t *testing.T, workerMode bool) (project, runID string) {
		t.Helper()
		f := newBudgetFixture(t)
		claim := f.claim(t)
		testutil.MustRecordCall(t, ctx, q, &domain.JobRun{ID: claim.RunID, ProjectID: claim.ProjectID})
		if workerMode {
			_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET dispatch_mode = 'worker' WHERE id = $1`, claim.RunID)
			require.NoError(t, err)
		}
		// A budget keeps the move from writing the cost itself, so it leaves the debt.
		f.projectBudget(t, domain.CostPeriodDay, 1_000_000, domain.CostBudgetHold)
		results, err := q.MoveRuns(ctx, []store.RunMove{{
			RunID: claim.RunID, From: domain.RunStateRunning, To: domain.RunStateCompleted, Claim: claim.Generation,
			Fields: store.RunFields{FinishedAt: store.WriteTime(time.Now())},
		}})
		require.NoError(t, err)
		require.NoError(t, results[0])
		_, err = testDB.Pool.Exec(ctx, `UPDATE run_cost_owed SET owed_at = now() - interval '5 minutes' WHERE run_id = $1`, claim.RunID)
		require.NoError(t, err)
		return f.project, claim.RunID
	}
	ledger := func(t *testing.T, runID string) (rows int, micro int64) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT count(*), COALESCE(sum(compute_cost_microusd), 0) FROM billing_cost_events WHERE run_id = $1`, runID).Scan(&rows, &micro))
		return rows, micro
	}
	owedLeft := func(t *testing.T, runID string) (n int) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM run_cost_owed WHERE run_id = $1`, runID).Scan(&n))
		return n
	}

	t.Run("USE-056 the sweep records the cost a dead process left owed, once", func(t *testing.T) {
		mr := miniredis.RunT(t)
		client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = client.Close() })
		recorder := usage.NewRunCostRecorder(usage.NewCostPGStore(testDB.Pool), client, nil)
		_, runID := finished(t, false)
		// The dead process held the run's Redis claim and never wrote the cost.
		require.NoError(t, mr.Set("strait:cost_recorded:"+runID, "1"))

		swept, err := recorder.SweepOwed(ctx)
		require.NoError(t, err)
		again, err := recorder.SweepOwed(ctx)
		require.NoError(t, err)

		assert.Equal(t, 1, swept)
		assert.Zero(t, again, "nothing is left to sweep")
		rows, micro := ledger(t, runID)
		assert.Equal(t, 1, rows)
		assert.Equal(t, usage.HTTPCostPerRunMicrousd, micro)
		assert.Zero(t, owedLeft(t, runID))
	})

	t.Run("USE-014 the sweep keeps the worker rate and leaves a cost the process wrote itself", func(t *testing.T) {
		recorder := usage.NewRunCostRecorder(usage.NewCostPGStore(testDB.Pool), nil, nil)
		project, runID := finished(t, true)
		require.NoError(t, recorder.RecordRunCost(ctx, project, runID, true))
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO run_cost_owed (run_id, project_id, worker_mode, owed_at) VALUES ($1, $2, true, now() - interval '5 minutes')`, runID, project)
		require.NoError(t, err)

		_, err = recorder.SweepOwed(ctx)
		require.NoError(t, err)

		rows, micro := ledger(t, runID)
		assert.Equal(t, 1, rows, "recorded once however often it is tried")
		assert.Equal(t, usage.WorkerCostPerRunMicrousd, micro)
		assert.Zero(t, owedLeft(t, runID))
	})

	t.Run("USE-056 a debt younger than the grace belongs to the process that is writing it", func(t *testing.T) {
		recorder := usage.NewRunCostRecorder(usage.NewCostPGStore(testDB.Pool), nil, nil)
		_, runID := finished(t, false)
		_, err := testDB.Pool.Exec(ctx, `UPDATE run_cost_owed SET owed_at = now() WHERE run_id = $1`, runID)
		require.NoError(t, err)

		swept, err := recorder.SweepOwed(ctx)

		require.NoError(t, err)
		assert.Zero(t, swept)
		rows, _ := ledger(t, runID)
		assert.Zero(t, rows)
		assert.Equal(t, 1, owedLeft(t, runID))
	})
}
