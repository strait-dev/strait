//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/usage"
)

// TestRunCostKilledAfterResult kills the worker that holds a run right after its result
// committed. A run no budget applies to has its cost written by the statement that finished it,
// so the kill leaves nothing owed. A run a budget applies to leaves a debt, the only record that it
// owes its cost, and the sweep must turn it into exactly one ledger row, one day's usage and no
// debt.
func TestRunCostKilledAfterResult(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget bool
	}{
		{name: "USE-057 no budget applies", budget: false},
		{name: "USE-056 a budget applies", budget: true},
	} {
		t.Run(tc.name, func(t *testing.T) { runCostKilledAfterResult(t, tc.budget) })
	}
}

// TestRunCostKilledAfterCall kills the worker that holds a run after its call was answered and
// before its result was written. The record of the call committed before the send, so the reaper
// that ends the run for the dead worker charges it.
func TestRunCostKilledAfterCall(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()

	s := Start(t, Config{Processes: jobKillProcesses(nil), Endpoint: EndpointConfig{Dedupe: true}})
	owner, survivor := s.Process("worker-1"), s.Process("worker-2")
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "cost-after-call", MaxAttempts: 1})
	require.NoError(t, err)

	require.NoError(t, survivor.Pause())
	owner.SetEnv(crashpoint.EnvVar, string(crashpoint.WorkerAfterDispatch))
	require.NoError(t, owner.Restart(ctx))
	owner.UnsetEnv(crashpoint.EnvVar)
	runID, err := s.TriggerRun(ctx, jobID, "cost-after-call")
	require.NoError(t, err)
	wctx, wcancel := context.WithTimeout(ctx, time.Minute)
	defer wcancel()
	require.NoError(t, waitExit(wctx, owner))
	require.True(t, owner.SelfKilled(), "worker-1 exited without its kill point")

	t.Run("RUNS-305 a run whose worker died after its call is charged once by the reaper", func(t *testing.T) {
		require.NoError(t, survivor.Resume())
		status, err := s.WaitRunStatus(ctx, runID, domain.RunStateName.IsFinal)
		require.NoError(t, err)
		assert.NotEqual(t, domain.RunStateCompleted, status, "the dead worker wrote no result")
		var ledger int
		require.NoError(t, s.DB.QueryRow(ctx,
			`SELECT count(*) FROM billing_cost_events WHERE project_id = $1 AND run_id = $2`,
			s.ProjectID(), runID).Scan(&ledger))
		assert.Equal(t, 1, ledger, "the run ended %s", status)
		assert.Len(t, s.Endpoint.CallsFor(runID), 1)
	})
}

func runCostKilledAfterResult(t *testing.T, budget bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()

	s := Start(t, Config{Processes: jobKillProcesses(nil), Endpoint: EndpointConfig{Dedupe: true}})
	owner, survivor := s.Process("worker-1"), s.Process("worker-2")
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "cost-after-result"})
	require.NoError(t, err)
	if budget {
		_, err := s.DB.Exec(ctx, `
			INSERT INTO cost_budgets (project_id, scope_kind, period, limit_microusd, on_breach)
			VALUES ($1, 'project', 'day', 1000000, 'warn')`, s.ProjectID())
		require.NoError(t, err)
	}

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
	completed := string(domain.RunStateCompleted)
	recorded := books{State: completed, Ledger: 1, Daily: usage.HTTPCostPerRunMicrousd}

	if !budget {
		// The cost committed with the result, before the worker could be killed: the sweep has
		// nothing to find, and nothing is written afterwards either.
		require.NoError(t, survivor.Resume())
		assert.Equal(t, recorded, read(t), "the cost commits with the result")
		time.Sleep(2 * time.Second)
		assert.Equal(t, recorded, read(t), "nothing is written twice")
		return
	}

	t.Run("USE-056 a kill after the result leaves the cost owed and unwritten", func(t *testing.T) {
		assert.Equal(t, books{State: completed, Owed: 1}, read(t))
	})

	require.NoError(t, survivor.Resume())

	t.Run("USE-056 the sweep records the cost of the dead worker's run once and clears the debt", func(t *testing.T) {
		// The grace is 30 seconds and the sweep runs every 30 seconds.
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Equal(c, recorded, read(c))
		}, 3*time.Minute, time.Second)
		time.Sleep(2 * time.Second)
		assert.Equal(t, recorded, read(t), "nothing is written twice")
	})
}
