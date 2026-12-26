package telemetry

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// TestOBS025_MetricsAreExposedInPrometheusFormatOnly pins the export path: the
// Prometheus handler serves the instruments, with tenant labels removed, and
// there is no OTLP metric push to keep in step with it.
//
//nolint:paralleltest // replaces the global meter provider
func TestOBS025_MetricsAreExposedInPrometheusFormatOnly(t *testing.T) {
	m, handler, shutdown, err := InitMetrics("obs025-svc", "test")
	require.NoError(t, err)
	t.Cleanup(func() { _ = shutdown(context.Background()) })

	m.RunTransitions.Add(context.Background(), 3, metric.WithAttributes(
		attribute.String("project_id", "proj-label-leak"),
		attribute.String("to_status", "completed"),
	))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", http.NoBody))
	require.Equal(t, http.StatusOK, rec.Code)
	body, err := io.ReadAll(rec.Body)
	require.NoError(t, err)

	assert.Contains(t, string(body), "# TYPE strait_run_transitions_total counter")
	assert.Contains(t, string(body), `to_status="completed"`)
	assert.NotContains(t, string(body), "project_id")
	assert.NotContains(t, string(body), "proj-label-leak")
}
