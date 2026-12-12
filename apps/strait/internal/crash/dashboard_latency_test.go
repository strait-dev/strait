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

// TestOutboxRelayDashboardLatencySteady measures commit to live update under a
// steady write rate with no kill: the P0 bar of one second at p99, on the outbox
// relay and Redis pub/sub. TestOutboxRelayDashboardLatency (DUR-066) measures
// the same while the leading relay dies.
func TestOutboxRelayDashboardLatencySteady(t *testing.T) {
	const (
		interval = 20 * time.Millisecond
		duration = 40 * time.Second
	)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	s := startRelayStack(t, nil)

	t.Run("EVT-016 EVT-203 EVT-204 LOAD-008 write to dashboard p99 stays under 1 s under steady writes", func(t *testing.T) {
		p := s.leaderA(ctx, t)
		stream := p.StartStream(ctx, interval)
		require.NoError(t, sleepCtx(ctx, duration))
		committed, err := stream.Stop()
		require.NoError(t, err)
		require.NotEmpty(t, committed)
		ids := make([]string, 0, len(committed))
		for id := range committed {
			ids = append(ids, id)
		}
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, ids))
		arrived := p.Feed.FirstArrivals()

		latencies := make([]time.Duration, 0, len(committed))
		for id, at := range committed {
			latencies = append(latencies, max(arrived[id].Sub(at), 0))
		}
		t.Logf("%d events: p50 %s p99 %s max %s", len(latencies),
			Percentile(latencies, 50).Round(time.Millisecond), Percentile(latencies, 99).Round(time.Millisecond), Percentile(latencies, 100).Round(time.Millisecond))
		assert.Greater(t, len(latencies), int(duration/interval)/2, "the stream fell far behind its rate")
		assert.Less(t, Percentile(latencies, 99), relayDashboardBound)
	})
}
