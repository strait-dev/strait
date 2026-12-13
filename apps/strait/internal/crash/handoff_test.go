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

// handoffs is how many step to step handoffs the latency check measures.
const handoffs = 50

// TestStepHandoffLatency proves that a step end wakes the next step: with a poll that never
// comes inside the test, a handoff that is not woken waits for the whole test.
func TestStepHandoffLatency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()

	// The config wants each of these timings above the one before it.
	slowPoll := map[string]string{
		"POLLER_INTERVAL":         "20s",
		"HEARTBEAT_INTERVAL":      "25s",
		"WORKER_DB_SYNC_INTERVAL": "30s",
		"STALE_THRESHOLD":         "80s",
	}
	s := Start(t, Config{
		Processes: []ProcessSpec{
			{Name: "api", Mode: ModeAPI},
			{Name: "worker-1", Mode: ModeWorker, Env: slowPoll},
		},
		Endpoint: EndpointConfig{Dedupe: true},
	})
	// The first run of a queue sets the queue up and warms the engine's caches.
	warmChain, err := s.CreateChain(ctx, "handoff-warm-up", 3)
	require.NoError(t, err)
	warmUp, err := s.TriggerPipeline(ctx, warmChain, "warm-up")
	require.NoError(t, err)
	_, err = s.WaitPipeline(ctx, warmUp, func(p PipelineRunState) bool { return p.Status.IsTerminal() })
	require.NoError(t, err)

	workflowID, err := s.CreateChain(ctx, "handoff-latency", handoffs+1)
	require.NoError(t, err)
	before := len(s.Endpoint.Calls())

	t.Run("a step end starts the next step within a quarter of a second, with no poll to save it", func(t *testing.T) {
		runID, err := s.TriggerPipeline(ctx, workflowID, "measured")
		require.NoError(t, err)
		// One handoff that is not woken waits for the poll, 20 s away: far past this.
		waitCtx, stop := context.WithTimeout(ctx, 30*time.Second)
		defer stop()
		p, err := s.WaitPipeline(waitCtx, runID, func(p PipelineRunState) bool { return p.Status.IsTerminal() })
		require.NoError(t, err, "a step was not started when the step before it ended")
		require.Equal(t, domain.WfStatusCompleted, p.Status)

		calls := s.Endpoint.Calls()[before:]
		require.Len(t, calls, handoffs+1)
		var waits []time.Duration
		for i := 1; i < len(calls); i++ {
			waits = append(waits, calls[i].At.Sub(calls[i-1].AnsweredAt))
		}
		t.Logf("handoff p50 %s p99 %s max %s",
			Percentile(waits, 50).Round(time.Millisecond), Percentile(waits, 99).Round(time.Millisecond), Percentile(waits, 100).Round(time.Millisecond))
		assert.Less(t, Percentile(waits, 99), 250*time.Millisecond)
	})
}
