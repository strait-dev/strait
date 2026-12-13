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

	"strait/internal/queue"
)

// Not parallel: it swaps the process-wide meter provider.
func TestHealthSamplerReportsTheTickLag(t *testing.T) {
	ctx := context.Background()
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	queue.ResetMetricsForTest()
	t.Cleanup(func() {
		otel.SetMeterProvider(previous)
		queue.ResetMetricsForTest()
	})
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, sql, args...)
		require.NoError(t, err)
	}
	name := "lag_" + newID()
	exec(`SELECT pgque.create_queue($1)`, name)
	t.Cleanup(func() { exec(`SELECT pgque.drop_queue($1, true)`, name) })
	age := func() {
		exec(`UPDATE pgque.tick SET tick_time = now() - interval '1 hour'
			WHERE tick_queue = (SELECT queue_id FROM pgque.queue WHERE queue_name = $1)`, name)
	}
	sampler, err := queue.NewHealthSampler(testDB.Pool, 0, nil)
	require.NoError(t, err)
	lag := func() float64 {
		t.Helper()
		sampler.SampleOnce(ctx)
		return tickLag(t, ctx, reader)
	}

	age()
	t.Run("OBS-101 the lag is the age of the last tick of the queue that waits longest", func(t *testing.T) {
		assert.InDelta(t, 3600, lag(), 60)
	})
	t.Run("OBS-101 a queue whose ticker is paused is not behind", func(t *testing.T) {
		exec(`SELECT pgque.set_queue_config($1, 'ticker_paused', 'true')`, name)
		assert.Less(t, lag(), 3000.0)
		exec(`SELECT pgque.set_queue_config($1, 'ticker_paused', 'false')`, name)
		assert.Greater(t, lag(), 3000.0)
	})
	t.Run("OBS-101 the ticker ticks an idle queue that is behind, and the lag is gone", func(t *testing.T) {
		exec(`SELECT pgque.ticker()`)
		assert.Less(t, lag(), 60.0)
	})
}

func tickLag(t *testing.T, ctx context.Context, reader sdkmetric.Reader) float64 {
	t.Helper()
	var metrics metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &metrics))
	for _, scope := range metrics.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name != "strait_queue_pgque_tick_lag_seconds" {
				continue
			}
			gauge, ok := metric.Data.(metricdata.Gauge[float64])
			require.True(t, ok)
			require.Len(t, gauge.DataPoints, 1, "the gauge carries no queue name, which would name a tenant")
			return gauge.DataPoints[0].Value
		}
	}
	require.FailNow(t, "the tick lag was not reported")
	return 0
}
