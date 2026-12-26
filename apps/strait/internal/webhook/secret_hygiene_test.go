package webhook

import (
	"bytes"
	"context"
	"encoding/base64"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The signing secret, the URL query token, and a sealed value must not reach
// the stored last_error or the logs, whatever way the delivery fails.
//
//nolint:paralleltest // replaces the process default logger
func TestEVT248_WebhookSinkKeepsSecretsOutOfLastErrorAndLogs_EVT139(t *testing.T) {
	// Not parallel: the test swaps the default logger.
	const (
		signing = "signing-secret-3c9e41"
		query   = "query-token-77ab20"
		sealed  = "sealed-value-aa19f0"
	)
	secrets := []string{signing, query, sealed, base64.StdEncoding.EncodeToString([]byte(sealed))}

	failures := []struct {
		name  string
		serve func(t *testing.T) string
	}{
		{name: "5xx", serve: func(t *testing.T) string {
			t.Helper()
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) }))
			t.Cleanup(ts.Close)
			return ts.URL
		}},
		{name: "4xx", serve: func(t *testing.T) string {
			t.Helper()
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadRequest) }))
			t.Cleanup(ts.Close)
			return ts.URL
		}},
		{name: "connection refused", serve: func(*testing.T) string {
			ts := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
			url := ts.URL
			ts.Close()
			return url
		}},
		{name: "timeout", serve: func(t *testing.T) string {
			t.Helper()
			release := make(chan struct{})
			ts := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
			t.Cleanup(ts.Close)
			t.Cleanup(func() { close(release) })
			return ts.URL
		}},
	}

	for _, fail := range failures {
		t.Run("EVT-248 webhook "+fail.name, func(t *testing.T) {
			var logBuf bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
			t.Cleanup(func() { slog.SetDefault(previous) })

			target := fail.serve(t) + "/hook?token=" + query
			store := &mockDeliveryStore{
				subURL: target,
				getSecretsFn: func(context.Context, string) (string, string, *time.Time, error) {
					return signing, "", nil, nil
				},
			}
			worker := NewDeliveryWorker(store, slog.Default(),
				WithAllowPrivateEndpoints(true),
				WithHTTPTransport(150*time.Millisecond, time.Second, 2, 2),
			)
			d := trigNewDelivery(target, 5)
			d.SubscriptionID = "sub-1"
			d.LastError = `{"event":"run.completed","sealed":"` + sealed + `"}`

			worker.attemptDelivery(context.Background(), d)

			require.Equal(t, 1, d.Attempts)
			for _, secret := range secrets {
				assert.NotContains(t, d.LastError, secret, "last_error after a failed attempt")
				assert.NotContains(t, logBuf.String(), secret, "log output")
			}
			assert.NotContains(t, d.LastError, "token=", "the URL query is not echoed")
			assert.NotEmpty(t, d.LastError, "a failure is still described")
		})
	}
}
