//go:build integration

package queue_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"
)

// Not parallel: it swaps the process-wide meter provider.
func TestHealthSamplerReportsTheDepthOfEachState(t *testing.T) {
	ctx := context.Background()
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	queue.ResetMetricsForTest()
	t.Cleanup(func() {
		otel.SetMeterProvider(previous)
		queue.ResetMetricsForTest()
	})

	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-queue-depth"))
	q := mustQueue(t)
	for range 5 {
		mustEnqueueRun(t, ctx, q, job)
	}
	require.NoError(t, q.ForceTick(ctx, "http"))
	claimed, err := q.DequeueN(ctx, 2)
	require.NoError(t, err)
	require.Len(t, claimed, 2)
	waiting := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, Status: domain.RunStateWaiting, Attempt: 1}
	require.NoError(t, st.CreateRun(ctx, waiting))

	sampler, err := queue.NewHealthSampler(testDB.Pool, 0, nil)
	require.NoError(t, err)
	sampler.SampleOnce(ctx)

	t.Run("DB-158 queued and running runs are counted apart", func(t *testing.T) {
		assert.Equal(t, map[string]int64{"queued": 3, "running": 2, "waiting": 1, "scheduled": 0, "dead_letter": 0},
			depthByStatus(t, ctx, reader))
	})

	t.Run("OBS-104 a state with no runs left reports zero", func(t *testing.T) {
		mustClean(t, ctx)
		sampler.SampleOnce(ctx)
		assert.Equal(t, map[string]int64{"queued": 0, "running": 0, "waiting": 0, "scheduled": 0, "dead_letter": 0},
			depthByStatus(t, ctx, reader))
	})
}

func depthByStatus(t *testing.T, ctx context.Context, reader sdkmetric.Reader) map[string]int64 {
	t.Helper()
	var metrics metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &metrics))
	depths := map[string]int64{}
	for _, scope := range metrics.ScopeMetrics {
		for _, metric := range scope.Metrics {
			gauge, ok := metric.Data.(metricdata.Gauge[int64])
			if !ok || metric.Name != "strait_queue_depth_by_status" {
				continue
			}
			for _, point := range gauge.DataPoints {
				status, ok := point.Attributes.Value("status")
				require.True(t, ok)
				depths[status.AsString()] = point.Value
			}
		}
	}
	return depths
}
