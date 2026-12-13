//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestGatewayKilledNearTheWorkerLimit kills a gateway that holds more than half of the workers one API
// key may connect, with the default limits. The streams of the dead gateway stay counted for a while,
// so some workers are refused at first. Every worker has to be back within the failover bound.
func TestGatewayKilledNearTheWorkerLimit(t *testing.T) {
	const connected = 60
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(6*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, GatewayProcesses, 2)
	workers := make([]*WorkerClient, connected)
	for i := range workers {
		workers[i] = g.worker(ctx, t, fmt.Sprintf("many-%d", i), g.addrs, nil)
	}
	back := func() int {
		n := 0
		for _, w := range workers {
			if w.Streams() > 1 {
				n++
			}
		}
		return n
	}
	killed := time.Now()
	require.NoError(t, g.Process("gateway-1").Kill())

	t.Run("WRK-115 workers over half of a limit are back on a live gateway within the failover bound", func(t *testing.T) {
		last := -1
		for time.Since(killed) < 2*failoverBound && last < connected {
			if n := back(); n != last {
				t.Logf("%6s after the kill: %d of %d workers are back", time.Since(killed).Round(100*time.Millisecond), n, connected)
				last = n
			}
			require.NoError(t, sleepCtx(ctx, 100*time.Millisecond))
		}
		require.Equal(t, connected, last)
		checkBar(t, "WRK-115", time.Since(killed), failoverBound, "from the kill until every worker is back")
	})
}
