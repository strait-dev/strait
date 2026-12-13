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

// The reaper must be able to monitor the dead letter queue of the store the
// binary hands it.
var _ ReaperStore = (*store.Queries)(nil)

// storeDepthReaperStore answers the depth query with the production result type.
type storeDepthReaperStore struct {
	*mockReaperStore

	depths []store.DLQJobDepth
	err    error
}

func (s *storeDepthReaperStore) ListDLQDepthByJob(context.Context) ([]store.DLQJobDepth, error) {
	return s.depths, s.err
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestMonitorDLQDepth_RecordsOneUnlabeledSeries(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	gauge, err := provider.Meter("test").Int64Gauge("strait_dlq_depth")
	require.NoError(t, err)

	st := &storeDepthReaperStore{mockReaperStore: &mockReaperStore{}}
	r := NewReaper(st, time.Second, 30*time.Second, 0, 0, false, nil).
		WithMetrics(&telemetry.Metrics{DLQDepth: gauge})

	points := func(t *testing.T) []metricdata.DataPoint[int64] {
		t.Helper()
		var data metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &data))
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name == "strait_dlq_depth" {
					g, ok := m.Data.(metricdata.Gauge[int64])
					require.True(t, ok)
					return g.DataPoints
				}
			}
		}
		return nil
	}

	t.Run("RUNS-306 sums the jobs past their threshold into a series with no job label", func(t *testing.T) {
		st.depths = []store.DLQJobDepth{
			{JobID: "job-a", DLQCount: 7, DLQAlertThreshold: 3},
			{JobID: "job-b", DLQCount: 8, DLQAlertThreshold: 4},
		}
		r.monitorDLQDepth(context.Background())

		got := points(t)
		require.Len(t, got, 1)
		assert.Equal(t, int64(15), got[0].Value)
		assert.Equal(t, 0, got[0].Attributes.Len())
	})

	t.Run("RUNS-306 a failed query leaves the last value", func(t *testing.T) {
		st.depths, st.err = nil, errors.New("dlq query failed")
		r.monitorDLQDepth(context.Background())

		got := points(t)
		require.Len(t, got, 1)
		assert.Equal(t, int64(15), got[0].Value)
	})

	t.Run("RUNS-306 returns to zero when no job is past its threshold", func(t *testing.T) {
		st.depths, st.err = nil, nil
		r.monitorDLQDepth(context.Background())

		got := points(t)
		require.Len(t, got, 1)
		assert.Equal(t, int64(0), got[0].Value)
	})
}
