package pipelines

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/domain"
)

// Not parallel: it swaps the package metrics.
//
//nolint:paralleltest // It swaps the package metrics.
func TestFailPipelineAndCancel_ActiveRunMetricWaitsForCommit(t *testing.T) {
	t.Run("OBS-048 counts a failed pipeline run only once its transition commits", func(t *testing.T) {
		reader := setupPipelineRuntimeMetrics(t)
		callback := NewStepCallback(&mockCallbackStore{}, nil, slog.Default())
		pending := &effects{}
		callback.effects = pending

		require.NoError(t, callback.failPipelineAndCancel(context.Background(),
			&domain.PipelineRun{ID: "wfr-1", ProjectID: "proj-1", Status: domain.WfStatusRunning},
			&domain.PipelineStepRun{PipelineRunID: "wfr-1", Error: "step failed"},
		))

		// A transition that rolls back runs none of its pending effects.
		assert.Zero(t, activeRunsSum(t, reader))

		pending.flush(context.Background())
		assert.Equal(t, int64(-1), activeRunsSum(t, reader))
	})
}

func activeRunsSum(t *testing.T, reader *sdkmetric.ManualReader) int64 {
	t.Helper()
	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &data))
	var total int64
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "strait_pipeline_active_runs" {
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
