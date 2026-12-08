//go:build crash

package crash

import (
	"context"
	"testing"
	"time"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/usage"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRunCostKilledAfterResult kills the worker that holds a run right after its result
// committed, before the cost is written. The debt the result left behind is the only record
// that the run owes its cost, and the sweep must turn it into exactly one ledger row, one
// day's usage and no debt.
func TestRunCostKilledAfterResult(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()

	s := Start(t, Config{Processes: jobKillProcesses(nil), Endpoint: EndpointConfig{Dedupe: true}})
	owner, survivor := s.Process("worker-1"), s.Process("worker-2")
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "cost-after-result"})
	require.NoError(t, err)

	// The survivor sleeps until the owner is dead, so no sweep runs while the gap is read.
	require.NoError(t, survivor.Pause())
	owner.SetEnv(crashpoint.EnvVar, string(crashpoint.WorkerAfterComplete))
	require.NoError(t, owner.Restart(ctx))
	owner.UnsetEnv(crashpoint.EnvVar)
	runID, err := s.TriggerRun(ctx, jobID, "cost-after-result")
	require.NoError(t, err)
	wctx, wcancel := context.WithTimeout(ctx, time.Minute)
	defer wcancel()
	require.NoError(t, waitExit(wctx, owner))
	require.True(t, owner.SelfKilled(), "worker-1 exited without its kill point")

	type books struct {
		State  string
		Ledger int
		Owed   int
		Daily  int64
	}
	read := func(t require.TestingT) (b books) {
		require.NoError(t, s.DB.QueryRow(ctx, `
			SELECT (SELECT state FROM runs WHERE id = $1),
			       (SELECT count(*) FROM billing_cost_events WHERE project_id = $2 AND run_id = $1)::int,
			       (SELECT count(*) FROM run_cost_owed WHERE run_id = $1)::int,
			       (SELECT COALESCE(SUM(amount), 0) FROM usage_daily WHERE project_id = $2 AND meter = 'compute_cost')::bigint`,
			runID, s.ProjectID()).Scan(&b.State, &b.Ledger, &b.Owed, &b.Daily))
		return b
	}

	t.Run("USE-056 a kill after the result leaves the cost owed and unwritten", func(t *testing.T) {
		assert.Equal(t, books{State: string(domain.RunStateCompleted), Owed: 1}, read(t))
	})

	require.NoError(t, survivor.Resume())

	t.Run("USE-056 the sweep records the cost of the dead worker's run once and clears the debt", func(t *testing.T) {
		// The grace is 30 seconds and the sweep runs every 30 seconds.
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Equal(c, books{State: string(domain.RunStateCompleted), Ledger: 1, Daily: usage.HTTPCostPerRunMicrousd}, read(c))
		}, 3*time.Minute, time.Second)
		time.Sleep(2 * time.Second)
		assert.Equal(t, books{State: string(domain.RunStateCompleted), Ledger: 1, Daily: usage.HTTPCostPerRunMicrousd}, read(t),
			"nothing is written twice")
	})
}
