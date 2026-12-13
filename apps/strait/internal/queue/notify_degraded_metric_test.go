package queue

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

//nolint:paralleltest // swaps the global meter provider
func TestOBS097_ADegradedEpisodeIsTimedOnceWhenItEnds(t *testing.T) {
	reader := setupQueueMetricsReader(t)
	n := NewQueueNotifier("postgres://unused", nil)
	episodes := func() uint64 {
		var collected metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(t.Context(), &collected))
		count := uint64(0)
		for _, scope := range collected.ScopeMetrics {
			for _, m := range scope.Metrics {
				if h, ok := m.Data.(metricdata.Histogram[float64]); ok && m.Name == "strait_queue_notify_degraded_duration_seconds" {
					for _, point := range h.DataPoints {
						count += point.Count
					}
				}
			}
		}
		return count
	}

	n.DegradedReset()
	assert.Zero(t, episodes(), "a reconnect with no episode times nothing")

	n.markDegraded()
	n.markDegraded()
	assert.Zero(t, episodes(), "an open episode is not timed")

	n.markListenConnected()
	n.DegradedReset()
	assert.EqualValues(t, 1, episodes())
}
