package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/store"
	"strait/internal/telemetry"
)

type queueDepthReaperStore struct {
	*mockReaperStore

	depths []store.QueueJobDepth
	err    error
}

func (s *queueDepthReaperStore) ListQueueDepthByJob(context.Context) ([]store.QueueJobDepth, error) {
	return s.depths, s.err
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestMonitorQueueDepth_RecordsOneUnlabeledSeries(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	gauge, err := provider.Meter("test").Int64Gauge("strait_queue_depth_per_job")
	require.NoError(t, err)

	st := &queueDepthReaperStore{mockReaperStore: &mockReaperStore{}}
	r := NewReaper(st, time.Second, 30*time.Second, 0, 0, false, nil).
		WithMetrics(&telemetry.Metrics{QueueDepthPerJob: gauge})

	points := func(t *testing.T) []metricdata.DataPoint[int64] {
		t.Helper()
		var data metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &data))
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name == "strait_queue_depth_per_job" {
					g, ok := m.Data.(metricdata.Gauge[int64])
					require.True(t, ok)
					return g.DataPoints
				}
			}
		}
		return nil
	}

	t.Run("OBS-050 sums the jobs past their threshold into a series with no job label", func(t *testing.T) {
		st.depths = []store.QueueJobDepth{
			{JobID: "job-a", QueuedCount: 7, QueueDepthAlertThreshold: 3},
			{JobID: "job-b", QueuedCount: 8, QueueDepthAlertThreshold: 4},
		}
		r.monitorQueueDepth(context.Background())

		got := points(t)
		require.Len(t, got, 1)
		assert.Equal(t, int64(15), got[0].Value)
		assert.Equal(t, 0, got[0].Attributes.Len())
	})

	t.Run("OBS-050 a failed query leaves the last value", func(t *testing.T) {
		st.depths, st.err = nil, errors.New("queue depth query failed")
		r.monitorQueueDepth(context.Background())

		got := points(t)
		require.Len(t, got, 1)
		assert.Equal(t, int64(15), got[0].Value)
	})

	t.Run("OBS-050 returns to zero when no job is past its threshold", func(t *testing.T) {
		st.depths, st.err = nil, nil
		r.monitorQueueDepth(context.Background())

		got := points(t)
		require.Len(t, got, 1)
		assert.Equal(t, int64(0), got[0].Value)
	})
}
