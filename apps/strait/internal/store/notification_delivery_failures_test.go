package store

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/domain"
)

//nolint:paralleltest // swaps the global meter provider
func TestOBS098_ADeliveryRowThatCannotBeQueuedIsCounted(t *testing.T) {
	previous := otel.GetMeterProvider()
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })

	create := func(dedupeKey string, scanErr error) error {
		q := New(&mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return scanErr }}
		}})
		return q.CreateNotificationDelivery(t.Context(), &domain.NotificationDelivery{
			ChannelID: "channel-1", ProjectID: "project-1", DedupeKey: dedupeKey,
		})
	}

	require.NoError(t, create("", nil))
	require.NoError(t, create("alert-1", pgx.ErrNoRows), "a duplicate is not a failure")
	require.Error(t, create("", errors.New("connection refused")))

	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &collected))
	failures := int64(0)
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			if sum, ok := m.Data.(metricdata.Sum[int64]); ok && m.Name == "strait_notification_delivery_failures_total" {
				for _, point := range sum.DataPoints {
					failures += point.Value
				}
			}
		}
	}
	assert.EqualValues(t, 1, failures)
}
