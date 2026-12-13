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
)

// TestGatewayLostWorkerKeepsKey kills a connected worker while it holds a
// task, so another worker gets the run.
func TestGatewayLostWorkerKeepsKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(6*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, GatewayProcesses, 1)

	lost := g.worker(ctx, t, "lost", g.addrs, func(c *WorkerClientConfig) { c.NoReconnect = true })
	lost.Hold()
	runID, err := g.TriggerRun(ctx, g.jobID, "lost-worker-1")
	require.NoError(t, err)
	held, err := lost.WaitTasks(ctx, 1)
	require.NoError(t, err)
	lost.Kill()

	next := g.worker(ctx, t, "next", g.addrs, nil)
	nctx, ncancel := context.WithTimeout(ctx, recoveryBound)
	defer ncancel()
	redone, err := next.WaitTasks(nctx, 1)
	require.NoError(t, err, "no worker got the lost run")

	t.Run("WRK-076 the attempt after a lost worker carries the lost attempt's idempotency key", func(t *testing.T) {
		require.Equal(t, runID, held[0].RunID)
		require.Equal(t, runID, redone[0].RunID)
		assert.NotEmpty(t, held[0].IdempotencyKey)
		assert.Equal(t, held[0].IdempotencyKey, redone[0].IdempotencyKey)
		status, err := g.WaitRunStatus(ctx, runID, isTerminal)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCompleted, status)
	})
}

// TestWorkerTaskRowKilled kills the process that runs a worker-mode run after it wrote the task row
// and before any worker got the task. The run may not wait for a task nobody will send.
func TestWorkerTaskRowKilled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(6*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, GatewayProcesses, 1)

	// Whichever of the two claims worker-mode runs is the one that dies.
	owners := []*Process{g.Process("engine"), g.Process("gateway-1")}
	for _, p := range owners {
		require.NoError(t, p.Kill())
		startArmed(ctx, t, p, crashpoint.WorkersAfterTaskRow)
	}
	w := g.worker(ctx, t, "survivor", g.addrs, nil)
	runID, err := g.TriggerRun(ctx, g.jobID, "task-row-1")
	require.NoError(t, err)

	var owner *Process
	select {
	case <-owners[0].Exited():
		owner = owners[0]
	case <-owners[1].Exited():
		owner = owners[1]
	case <-ctx.Done():
		require.Fail(t, "no process reached its kill point")
	}
	require.True(t, owner.SelfKilled(), "%s exited without its kill point", owner.Name())
	require.Empty(t, w.Tasks(), "the kill point comes before the worker is told")
	for _, p := range owners {
		require.NoError(t, p.Restart(ctx))
	}

	t.Run("WRK-124 a run whose owner dies after the task row and before the send is run once by a worker", func(t *testing.T) {
		rctx, rcancel := context.WithTimeout(ctx, recoveryBound)
		defer rcancel()
		status, err := g.WaitRunStatus(rctx, runID, isTerminal)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCompleted, status)
		tasks := tasksFor(runID, w)
		require.Len(t, tasks, 1)
		assert.NotEmpty(t, tasks[0].IdempotencyKey)

		var open int
		require.NoError(t, g.DB.QueryRow(ctx,
			`SELECT count(*) FROM worker_tasks WHERE run_id = $1 AND status IN ('assigned', 'accepted')`, runID).Scan(&open))
		assert.Zero(t, open, "the task of the killed process stays open")
	})
}
