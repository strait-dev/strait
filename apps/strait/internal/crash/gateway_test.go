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

// TestWorkerTaskRowKilled kills the engine after it wrote the task row of a run and before it told the
// gateway. The run may not wait for a process that is gone.
func TestWorkerTaskRowKilled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(6*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, GatewayProcesses, 1)

	engine := g.Process("engine")
	require.NoError(t, engine.Kill())
	startArmed(ctx, t, engine, crashpoint.WorkersAfterTaskRow)
	w := g.worker(ctx, t, "survivor", g.addrs, nil)
	runID, err := g.TriggerRun(ctx, g.jobID, "task-row-1")
	require.NoError(t, err)
	requireKilledAtPoint(ctx, t, engine)
	require.NoError(t, engine.Restart(ctx))

	t.Run("WRK-124 a run whose engine dies after the task row is completed and leaves no open task", func(t *testing.T) {
		// The gateway's poll may find the row after its engine died, so the call can be made twice. Both
		// carry the key of the run.
		requireRunCompleted(ctx, t, g, runID)
		tasks := tasksFor(runID, w)
		require.NotEmpty(t, tasks)
		for _, task := range tasks {
			assert.Equal(t, tasks[0].IdempotencyKey, task.IdempotencyKey)
			assert.NotEmpty(t, task.IdempotencyKey)
		}
		requireNoOpenTask(ctx, t, g, runID)
	})
}

// TestGatewayKilledInDelivery kills the gateway at each step between its claim of a task and the
// worker's answer.
func TestGatewayKilledInDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, GatewayProcesses, 2)
	first := g.Process("gateway-1")

	t.Run("WRK-128 a task claimed by a gateway that dies before the send is run by a worker of another one", func(t *testing.T) {
		require.NoError(t, first.Kill())
		startArmed(ctx, t, first, crashpoint.WorkersAfterDeliveryClaim)
		w := g.worker(ctx, t, "claimed", g.addrs, nil)
		runID, err := g.TriggerRun(ctx, g.jobID, "after-claim-1")
		require.NoError(t, err)
		requireKilledAtPoint(ctx, t, first)

		requireRunCompleted(ctx, t, g, runID)
		tasks := tasksFor(runID, w)
		require.Len(t, tasks, 1, "the worker never saw the task the dead gateway had claimed")
		assert.Equal(t, g.addrs[1], tasks[0].Gateway)
		requireNoOpenTask(ctx, t, g, runID)
		w.Stop()
	})

	t.Run("WRK-128 a task a worker got from a gateway that dies then is run again with the same key", func(t *testing.T) {
		if first.Running() {
			require.NoError(t, first.Kill())
		}
		startArmed(ctx, t, first, crashpoint.WorkersAfterSend)
		w := g.worker(ctx, t, "sent", g.addrs, nil)
		w.Hold()
		runID, err := g.TriggerRun(ctx, g.jobID, "after-send-1")
		require.NoError(t, err)
		requireKilledAtPoint(ctx, t, first)
		w.Release()

		requireRunCompleted(ctx, t, g, runID)
		tasks := tasksFor(runID, w)
		// The bytes of the assignment may have died with the process.
		require.NotEmpty(t, tasks)
		require.LessOrEqual(t, len(tasks), 2)
		attempts := map[int32]int{}
		for _, task := range tasks {
			attempts[task.Attempt]++
			assert.Equal(t, tasks[0].IdempotencyKey, task.IdempotencyKey)
		}
		for attempt, n := range attempts {
			assert.Equal(t, 1, n, "attempt %d has two owners", attempt)
		}
		requireNoOpenTask(ctx, t, g, runID)
	})
}

func requireKilledAtPoint(ctx context.Context, t *testing.T, p *Process) {
	t.Helper()
	select {
	case <-p.Exited():
	case <-ctx.Done():
		require.Fail(t, "no process reached its kill point")
	}
	require.True(t, p.SelfKilled(), "%s exited without its kill point", p.Name())
}

func requireRunCompleted(ctx context.Context, t *testing.T, g gatewayStack, runID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, recoveryBound)
	defer cancel()
	status, err := g.WaitRunStatus(ctx, runID, isTerminal)
	require.NoError(t, err)
	require.Equal(t, domain.RunStateCompleted, status)
}

// requireNoOpenTask waits for the sweep that closes the task of a process that died.
func requireNoOpenTask(ctx context.Context, t *testing.T, g gatewayStack, runID string) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var open int
		assert.NoError(c, g.DB.QueryRow(ctx,
			`SELECT count(*) FROM worker_tasks WHERE run_id = $1 AND status IN ('assigned', 'accepted')`, runID).Scan(&open))
		assert.Zero(c, open)
	}, recoveryBound, 100*time.Millisecond)
}
