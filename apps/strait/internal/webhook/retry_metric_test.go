package webhook

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/telemetry"
)

//nolint:paralleltest // InitMetrics sets the global meter provider
func TestWebhookRetriesAreCounted(t *testing.T) {
	t.Run("OBS-089 a send after the first is counted as a retry, alone or in a batch", func(t *testing.T) {
		metrics, handler, shutdown, err := telemetry.InitMetrics("webhook-test", "test")
		require.NoError(t, err)
		t.Cleanup(func() { _ = shutdown(context.Background()) })
		target := trigStatusServer(t, http.StatusServiceUnavailable, nil)
		worker := NewDeliveryWorker(&mockDeliveryStore{}, slog.Default(),
			WithAllowPrivateEndpoints(true),
			WithHTTPTransport(5*time.Second, time.Second, 2, 2),
			WithMetrics(metrics),
		)
		scrape := func() string {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", nil))
			return rec.Body.String()
		}

		d := trigNewDelivery(target.URL, 5)
		worker.attemptDelivery(context.Background(), d)
		assert.NotContains(t, scrape(), "\nstrait_webhook_retry_attempts_total{", "a first send is not a retry")

		worker.attemptDelivery(context.Background(), d)
		assert.Regexp(t, `\nstrait_webhook_retry_attempts_total\{[^}]*\} 1\n`, scrape())

		second, third := *trigNewDelivery(target.URL, 5), *trigNewDelivery(target.URL, 5)
		second.Attempts = 1
		third.ID = "whd-status-2"
		worker.attemptBatchDelivery(context.Background(), target.URL, []domain.WebhookDelivery{second, third})
		assert.Regexp(t, `\nstrait_webhook_retry_attempts_total\{[^}]*\} 2\n`, scrape())
	})
}
