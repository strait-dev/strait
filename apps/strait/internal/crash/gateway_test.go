//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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
