package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Not parallel: InitMetrics replaces the global meter provider.
//
//nolint:paralleltest // replaces the global meter provider
func TestDLQDepthGauge_ExportedName(t *testing.T) {
	t.Run("RUNS-306 exports the gauge under the name the alert rules query", func(t *testing.T) {
		m, handler, shutdown, err := InitMetrics("runs306-svc", "test")
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, shutdown(context.Background())) })

		m.DLQDepth.Record(context.Background(), 3)
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", http.NoBody))

		assert.Contains(t, recorder.Body.String(), "\nstrait_dlq_depth{")
	})
}
