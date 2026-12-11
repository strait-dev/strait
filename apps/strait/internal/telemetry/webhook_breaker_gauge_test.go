package telemetry

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type fixedBreakerCounts struct{ open, halfOpen int64 }

func (f fixedBreakerCounts) EndpointCounts() (open, halfOpen int64) { return f.open, f.halfOpen }

func TestObserveWebhookBreakers(t *testing.T) {
	t.Parallel()

	t.Run("OBS-058 one series per state, with no endpoint label", func(t *testing.T) {
		t.Parallel()
		reader := sdkmetric.NewManualReader()
		meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
		gauge, err := meter.Int64ObservableGauge("strait_webhook_circuit_breaker_endpoints")
		require.NoError(t, err)
		metrics := &Metrics{WebhookBreakerEndpoints: gauge}

		require.NoError(t, metrics.ObserveWebhookBreakers(meter, fixedBreakerCounts{open: 3, halfOpen: 1}))

		var collected metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &collected))
		require.Len(t, collected.ScopeMetrics, 1)
		data, ok := collected.ScopeMetrics[0].Metrics[0].Data.(metricdata.Gauge[int64])
		require.True(t, ok)
		got := map[string]int64{}
		for _, point := range data.DataPoints {
			require.Equal(t, 1, point.Attributes.Len())
			state, ok := point.Attributes.Value("state")
			require.True(t, ok)
			got[state.AsString()] = point.Value
		}
		assert.Equal(t, map[string]int64{"open": 3, "half_open": 1}, got)
	})
}
