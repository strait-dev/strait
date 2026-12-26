//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

// staleStreamBound is how soon a gateway closes the stream of a worker that another gateway has, once
// it reaches the database again: it looks at a stream that says nothing every WORKER_DB_SYNC_INTERVAL.
const staleStreamBound = 15 * time.Second

// TestGatewayPartition cuts a gateway off from its worker and from the database while the worker runs
// an attempt. Nothing closes, so the gateway goes on holding a stream for a worker that has connected
// to another one.
func TestGatewayPartition(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(15*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, roomyGateways, 2)
	clock := newKillClock(t)
	database, err := g.PartitionPostgres(ctx, g.Process("gateway-1"))
	require.NoError(t, err)
	network, err := g.NewPartition(ctx, g.addrs[0])
	require.NoError(t, err)

	accepted := map[string]string{}
	var workers []*WorkerClient
	var slowestMove, slowestClose time.Duration
	for round := range gatewayRounds {
		moved, closed := g.partitionRound(ctx, t, clock, round, database, network, accepted, &workers)
		slowestMove, slowestClose = max(slowestMove, moved), max(slowestClose, closed)
	}
	t.Logf("%d partitions: the run ended through the live gateway at most %s after the worker reconnected, and the stale stream was closed at most %s after the heal",
		gatewayRounds, slowestMove.Round(time.Millisecond), slowestClose.Round(time.Millisecond))

	t.Run("WRK-117 no run is lost or repeated beyond its key across the partitions", func(t *testing.T) {
		g.checkWorkerRuns(ctx, t, accepted, workers...)
	})

	t.Run("WRK-117 the stale gateway closes its stream itself", func(t *testing.T) {
		assert.Less(t, slowestClose, staleStreamBound)
		for _, name := range []string{"gateway-1", "gateway-2"} {
			p := g.Process(name)
			assert.True(t, p.Running(), "%s exited", name)
		}
	})
}

// partitionRound is one partition and its heal. In even rounds only the way from the gateway to its
// worker heals at first, so the end of the stream can be the gateway's doing alone: it hears neither
// the worker's close nor an answer to a ping. In odd rounds the worker's late answer arrives while the
// gateway still has no database, and waits there for it.
func (g gatewayStack) partitionRound(
	ctx context.Context, t *testing.T, clock killClock, round int, database, network *Partition,
	accepted map[string]string, workers *[]*WorkerClient,
) (moved, closed time.Duration) {
	t.Helper()
	const id = "partitioned"
	stale := g.worker(ctx, t, id, []string{network.Addr()}, func(c *WorkerClientConfig) { c.NoReconnect = true })
	stale.Hold()
	require.NoError(t, sleepCtx(ctx, routeView))
	runs := g.triggerRuns(ctx, t, fmt.Sprintf("partition-%d", round), 1)
	addTo(accepted, runs)
	first := waitNewTasks(ctx, t, stale, 0, 1)[0]
	require.EqualValues(t, 1, first.Attempt)

	require.NoError(t, sleepCtx(ctx, clock.upTo(300*time.Millisecond)))
	network.Stop(BothWays)
	database.Stop(BothWays)
	require.NoError(t, sleepCtx(ctx, clock.upTo(300*time.Millisecond)))

	reconnected := time.Now()
	fresh := g.worker(ctx, t, id, g.addrs[1:], nil)
	*workers = append(*workers, stale, fresh)
	g.requireCompleted(ctx, t, runs)
	moved = time.Since(reconnected)
	again := tasksFor(first.RunID, fresh)
	require.Len(t, again, 1, "round %d: calls through the live gateway", round)
	require.EqualValues(t, 2, again[0].Attempt, "round %d", round)
	require.Equal(t, 1, network.Open(), "round %d: the stale stream ended during the partition", round)

	stale.Release()
	healed := time.Now()
	if round%2 == 0 {
		database.Heal(BothWays)
		network.Heal(ToClient)
	} else {
		network.Heal(BothWays)
		require.NoError(t, sleepCtx(ctx, clock.upTo(300*time.Millisecond)))
		database.Heal(BothWays)
	}
	waitStreamEnd(ctx, t, stale, staleStreamBound)
	closed = time.Since(healed)
	network.Heal(BothWays)
	require.EventuallyWithT(t, func(c *assert.CollectT) { assert.Zero(c, network.Open()) }, staleStreamBound, 10*time.Millisecond)

	rows, err := g.taskRows(ctx, runs)
	require.NoError(t, err)
	require.Len(t, rows, 2, "round %d", round)
	require.Nil(t, rows[0].Answer, "round %d: the answer of the stale stream was stored", round)
	require.Equal(t, domain.WorkerTaskStatusFailed, rows[0].Status, "round %d", round)
	require.Equal(t, domain.WorkerTaskStatusCompleted, rows[1].Status, "round %d", round)

	// The worker belongs to the live gateway, which still gets its runs.
	later := g.triggerRuns(ctx, t, fmt.Sprintf("after-partition-%d", round), 1)
	addTo(accepted, later)
	g.requireCompleted(ctx, t, later)
	require.Len(t, tasksFor(later[fmt.Sprintf("after-partition-%d-0", round)], fresh), 1, "round %d", round)
	var holder string
	require.NoError(t, g.DB.QueryRow(ctx, `SELECT COALESCE(gateway_id, '') FROM workers WHERE project_id = $1 AND id = $2 AND status = 'active'`,
		g.ProjectID(), id).Scan(&holder))
	require.Equal(t, rows[1].Gateway, holder, "round %d: the stale gateway took the worker back", round)
	require.Equal(t, 1, fresh.Streams(), "round %d: the heal cost the worker its live stream", round)
	g.retire(ctx, t, fresh)
	return moved, closed
}

// waitStreamEnd waits until the stream of a worker that does not reconnect is over.
func waitStreamEnd(ctx context.Context, t *testing.T, w *WorkerClient, within time.Duration) {
	t.Helper()
	ended := make(chan struct{})
	wait := tasks.New(t)
	wait.Go(func() {
		w.loop.Wait()
		close(ended)
	})
	ctx, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	select {
	case <-ended:
	case <-ctx.Done():
		require.Fail(t, "the stream of "+w.cfg.WorkerID+" is still open")
	}
}
