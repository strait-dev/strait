//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"
)

// claimDurations returns the claims timed so far, by result.
func claimDurations(t *testing.T, reader *sdkmetric.ManualReader) map[string]uint64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	counts := map[string]uint64{}
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "strait_queue_claim_duration_seconds" {
				continue
			}
			histogram, ok := m.Data.(metricdata.Histogram[float64])
			require.True(t, ok)
			for _, point := range histogram.DataPoints {
				result, found := point.Attributes.Value("result")
				require.True(t, found)
				require.Equal(t, 1, point.Attributes.Len(), "the route is not a label")
				counts[result.AsString()] += point.Count
			}
		}
	}
	return counts
}

func TestClaimDurationIsRecorded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	previous := otel.GetMeterProvider()
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	queue.ResetMetricsForTest()
	t.Cleanup(func() {
		otel.SetMeterProvider(previous)
		queue.ResetMetricsForTest()
	})

	t.Run("OBS-086 a claim from a route is timed by what it returned", func(t *testing.T) {
		st := mustStore(t)
		job := mustCreateJob(t, ctx, st, testutil.ID("project-claim-duration"))
		q := mustPgQueQueue(t)
		require.NoError(t, q.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}))
		require.NoError(t, q.ForceTick(ctx, "http"))

		claimed, err := q.DequeueN(ctx, 1)
		require.NoError(t, err)
		require.Len(t, claimed, 1)
		assert.EqualValues(t, 1, claimDurations(t, reader)["claimed"])

		claimed, err = q.DequeueN(ctx, 1)
		require.NoError(t, err)
		require.Empty(t, claimed)
		assert.EqualValues(t, 1, claimDurations(t, reader)["empty"])
	})
}
