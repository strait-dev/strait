package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// Not parallel: InitMetrics replaces the global meter provider.
//
//nolint:paralleltest // replaces the global meter provider
func TestQueueDepthGauges_ExportedNames(t *testing.T) {
	t.Run("OBS-049 exports the queue depth gauges under the names the rules and dashboards query", func(t *testing.T) {
		// The server observes queue depth through the "strait" meter, so the
		// instruments have to come from it too.
		m, handler, shutdown, err := InitMetrics("strait", "test")
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, shutdown(context.Background())) })

		registration, err := otel.Meter("strait").RegisterCallback(func(_ context.Context, o metric.Observer) error {
			o.ObserveInt64(m.QueueDepth, 4)
			return nil
		}, m.QueueDepth)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, registration.Unregister()) })
		m.QueueDepthPerJob.Record(context.Background(), 5)

		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", http.NoBody))

		body := recorder.Body.String()
		assert.Contains(t, body, "\nstrait_queue_depth{")
		assert.Contains(t, body, "\nstrait_queue_depth_per_job{")
		assert.NotContains(t, body, "strait_queue_depth_ratio")
		assert.NotContains(t, body, "strait_queue_depth_per_job_ratio")
	})
}
