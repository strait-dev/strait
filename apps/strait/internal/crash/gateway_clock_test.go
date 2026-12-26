//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGatewayKilledWithAFastClock kills a gateway whose clock is an hour ahead. The lease of its worker
// ends on the clock of the database, so the engine stops choosing that worker as soon as it does for a
// gateway with a right clock.
func TestGatewayKilledWithAFastClock(t *testing.T) {
	const (
		// lease is three times the WORKER_HEARTBEAT_TIMEOUT of quickAnswerGateways.
		lease = 9 * time.Second
		slack = 2 * time.Second
	)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(6*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, quickAnswerGateways, 2)
	victim, clock := g.Process("gateway-1"), NewClock(t)
	victim.UseClock(ClockBinary(t), clock)
	require.NoError(t, clock.Set(time.Hour))
	require.NoError(t, victim.Restart(ctx))
	require.NoError(t, clock.WaitApplied(ctx))

	g.worker(ctx, t, "on-the-fast-clock", g.addrs[:1], func(c *WorkerClientConfig) {
		c.Slots = 4
		c.NoReconnect = true
	})
	// It has fewer slots than the other worker, so the engine asks the other one first.
	standby := g.worker(ctx, t, "standby", g.addrs[1:], func(c *WorkerClientConfig) { c.Slots = 2 })
	leaseLeft := func() time.Duration {
		var seconds float64
		require.NoError(t, g.DB.QueryRow(ctx, `
			SELECT COALESCE(max(extract(epoch FROM stream_lease_expires_at - now())), 0)::float8
			FROM workers WHERE project_id = $1 AND id = 'on-the-fast-clock' AND status = 'active'`, g.ProjectID()).Scan(&seconds))
		return time.Duration(seconds * float64(time.Second))
	}
	// Longer than a lease, so the one the registration wrote has been renewed.
	require.NoError(t, sleepCtx(ctx, lease+slack))
	require.Positive(t, leaseLeft(), "the gateway with the fast clock holds its worker")
	before := g.triggerRuns(ctx, t, "before-fast-kill", 1)
	g.requireCompleted(ctx, t, before)
	rows, err := g.taskRows(ctx, before)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "on-the-fast-clock", rows[0].Worker)

	require.NoError(t, victim.Kill())

	t.Run("WRK-284 the lease of the dead gateway's worker is no longer than one lease", func(t *testing.T) {
		assert.LessOrEqual(t, leaseLeft(), lease)
	})

	t.Run("WRK-284 a lease after the kill the engine gives its worker no more runs", func(t *testing.T) {
		require.NoError(t, sleepCtx(ctx, lease+slack))
		after := g.triggerRuns(ctx, t, "after-fast-kill", 4)
		g.requireCompleted(ctx, t, after)
		rows, err := g.taskRows(ctx, after)
		require.NoError(t, err)
		assert.Len(t, rows, len(after), "each run had one task")
		for _, row := range rows {
			assert.Equal(t, "standby", row.Worker)
		}
		g.checkWorkerRuns(ctx, t, after, standby)
	})
}
