package scheduler

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/telemetry"
)

func counterTotal(t *testing.T, reader *sdkmetric.ManualReader, name string) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	var total int64
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != name {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, point := range sum.DataPoints {
				total += point.Value
			}
		}
	}
	return total
}

//nolint:paralleltest // swaps the global meter provider
func TestHeartbeatReclaimsAreCounted(t *testing.T) {
	previous := otel.GetMeterProvider()
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	queue.ResetMetricsForTest()
	t.Cleanup(func() {
		otel.SetMeterProvider(previous)
		queue.ResetMetricsForTest()
	})

	t.Run("OBS-087 each run taken from a silent worker is counted once", func(t *testing.T) {
		s := staleStore(staleRun("retry", "job-1", 1), staleRun("dead", "job-1", 3), staleRun("beat-again", "job-1", 1))
		s.refused = map[string]error{"beat-again": store.ErrRunConflict}

		NewReaper(s, time.Second, 30*time.Second, 0, 0, false, &callbackLog{}).reapStale(context.Background())

		assert.EqualValues(t, 2, counterTotal(t, reader, "strait_queue_heartbeat_reclaims_total"))
	})
}

func TestQueuedDelayedRunsAreCounted(t *testing.T) {
	t.Parallel()

	t.Run("OBS-088 the poller counts the delayed runs it queues", func(t *testing.T) {
		t.Parallel()
		reader := sdkmetric.NewManualReader()
		queued, err := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).
			Meter("test").Int64Counter("strait_scheduler_poller_runs_queued_total")
		require.NoError(t, err)
		batches := []int64{2, 1}
		poller := NewDelayedPoller(&mockPollerStore{
			activateDueRunsFn: func(context.Context, int) (int64, error) {
				next := batches[0]
				batches = batches[1:]
				return next, nil
			},
			nextRunDelayFn: func(context.Context) (time.Duration, bool, error) { return 0, true, nil },
		}, slog.Default(), time.Second).
			WithBatchLimit(2).
			WithMetrics(&telemetry.Metrics{PollerRunsQueued: queued})

		require.Zero(t, poller.look(t.Context(), 0), "a full batch is followed at once")
		require.Positive(t, poller.look(t.Context(), 0))

		assert.EqualValues(t, 3, counterTotal(t, reader, "strait_scheduler_poller_runs_queued_total"))
	})
}
