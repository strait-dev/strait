//go:build integration

package workers

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	workerv1 "strait/internal/workers/proto/workerv1"
)

type workerRunCost struct {
	LedgerRows int
	Mode       string
	Ledger     int64
	Meter      int64
}

func readWorkerRunCost(t *testing.T, ctx context.Context, env *testutil.TestEnv, projectID, runID string) workerRunCost {
	t.Helper()
	var c workerRunCost
	require.NoError(t, env.DB.Pool.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM billing_cost_events WHERE run_id = $2),
			(SELECT COALESCE(max(dispatch_mode), '') FROM billing_cost_events WHERE run_id = $2),
			(SELECT COALESCE(sum(compute_cost_microusd), 0)::bigint FROM billing_cost_events WHERE run_id = $2),
			(SELECT COALESCE(sum(amount), 0)::bigint FROM usage_daily WHERE project_id = $1 AND meter = 'compute_cost')`,
		projectID, runID).Scan(&c.LedgerRows, &c.Mode, &c.Ledger, &c.Meter))
	return c
}

// TestIntegration_RUNS146_FallbackEndedRunsAreCharged pins that a run ended by a report
// nobody waits for is charged under the worker plane's database role, once, however often
// the worker repeats the report.
func TestIntegration_RUNS146_FallbackEndedRunsAreCharged(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)
	owner := store.New(env.DB.Pool)

	// A session's context carries its credential's project, as the auth interceptor sets it.
	result := func(status string) func(*workerService, string, string, string, string) {
		return func(svc *workerService, projectID, workerID, runID, taskID string) {
			ctx := store.ProjectScopedContext(ctx, projectID)
			require.NoError(t, svc.handleTaskResult(ctx, workerID, projectID, assignedTaskResult(runID, taskID, status)))
		}
	}
	reconnect := func(status string) func(*workerService, string, string, string, string) {
		return func(svc *workerService, projectID, workerID, runID, taskID string) {
			ctx := store.ProjectScopedContext(ctx, projectID)
			svc.reconcileInFlightTasks(ctx, workerID, projectID, []*workerv1.InFlightTask{
				{RunId: runID, AssignmentId: taskID, Attempt: 1, Status: status},
			})
		}
	}

	tests := []struct {
		name  string
		end   func(svc *workerService, projectID, workerID, runID, taskID string)
		state domain.RunStateName
	}{
		{name: "a late success result", end: result("success"), state: domain.RunStateCompleted},
		{name: "a late failure result", end: result("failed"), state: domain.RunStateFailed},
		{name: "a reconnect that reports completed", end: reconnect("completed"), state: domain.RunStateCompleted},
		{name: "a reconnect that reports failed", end: reconnect("failed"), state: domain.RunStateFailed},
	}
	for _, tc := range tests {
		t.Run("RUNS-146 "+tc.name, func(t *testing.T) {
			app := workerPlaneAppRole(t, ctx, env)
			projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, owner, env)
			svc := fallbackService(app)

			tc.end(svc, projectID, workerID, runID, taskID)

			require.Equal(t, string(tc.state), runStatus(t, ctx, env, runID))
			want := workerRunCost{LedgerRows: 1, Mode: "worker", Ledger: domain.WorkerRunCostMicroUSD, Meter: domain.WorkerRunCostMicroUSD}
			assert.Equal(t, want, readWorkerRunCost(t, ctx, env, projectID, runID))

			tc.end(svc, projectID, workerID, runID, taskID)

			assert.Equal(t, want, readWorkerRunCost(t, ctx, env, projectID, runID), "a repeated report charges nothing")
		})
	}
}
