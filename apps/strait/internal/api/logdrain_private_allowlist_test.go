package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
)

func newDrainAllowlistServer(t *testing.T, allowed ...string) (*Server, *APIStoreMock) {
	t.Helper()
	ms := webhookSubStore()
	ms.CreateLogDrainFunc = func(_ context.Context, drain *domain.LogDrain) error {
		drain.CreatedAt = time.Now()
		drain.UpdatedAt = time.Now()
		return nil
	}
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       testJWTSigningKey,
			SecretEncryptionKey: "test-encryption-key-32-chars-ok",
		},
		Store:             ms,
		Queue:             &mockQueue{},
		Encryptor:         &mockEncryptor{},
		LogDrainAllowlist: parseTestAllowlist(t, allowed),
	})
	closeOnCleanup(t, srv)
	return srv, ms
}

func postLogDrain(t *testing.T, srv *Server, endpoint string) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"project_id":   "proj-1",
		"name":         "private-collector",
		"drain_type":   "http",
		"endpoint_url": endpoint,
		"auth_type":    "bearer",
		"auth_config":  map[string]string{"token": "t"},
	})
	require.NoError(t, err)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/log-drains", string(body)))
	return w
}

func postWebhookSubTo(t *testing.T, srv *Server, endpoint string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/webhooks/subscriptions",
		`{"project_id":"proj-1","webhook_url":"`+endpoint+`","event_types":["run.completed"],"secret":"s3cret"}`))
	return w
}

func TestLogDrain_ListedPrivateEndpointIsAccepted_EVT271(t *testing.T) {
	t.Parallel()
	srv, ms := newDrainAllowlistServer(t, "10.20.0.0/16", "127.0.0.1")

	for _, endpoint := range []string{
		"http://10.20.4.5/push",
		"http://10.20.4.5:3100/loki/api/v1/push",
		"http://127.0.0.1:8088/services/collector",
	} {
		w := postLogDrain(t, srv, endpoint)
		assert.Equal(t, http.StatusCreated, w.Code, "%s: %s", endpoint, w.Body.String())
	}
	assert.Len(t, ms.CreateLogDrainCalls(), 3)
}

func TestLogDrain_UnlistedPrivateEndpointIsRefused_EVT272(t *testing.T) {
	t.Parallel()

	t.Run("EVT-272 a list that does not cover the endpoint", func(t *testing.T) {
		t.Parallel()
		srv, ms := newDrainAllowlistServer(t, "10.20.0.0/16")
		for _, endpoint := range []string{
			"http://10.99.0.1/push", "http://192.168.1.9/push", "http://127.0.0.1/push", "http://localhost/push",
			"http://169.254.169.254/latest/meta-data/", "http://metadata.google.internal/",
		} {
			w := postLogDrain(t, srv, endpoint)
			assert.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", endpoint, w.Body.String())
		}
		assert.Empty(t, ms.CreateLogDrainCalls())
	})

	t.Run("EVT-272 no list refuses every private endpoint", func(t *testing.T) {
		t.Parallel()
		srv, ms := newDrainAllowlistServer(t)
		for _, endpoint := range []string{"http://10.20.4.5/push", "http://127.0.0.1/push"} {
			w := postLogDrain(t, srv, endpoint)
			assert.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", endpoint, w.Body.String())
		}
		assert.Empty(t, ms.CreateLogDrainCalls())
	})

	t.Run("EVT-272 a metadata address stays refused when a listed range spans it", func(t *testing.T) {
		t.Parallel()
		srv, ms := newDrainAllowlistServer(t, "169.254.0.0/16")
		w := postLogDrain(t, srv, "http://169.254.169.254/latest/meta-data/")
		assert.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		assert.Empty(t, ms.CreateLogDrainCalls())
	})
}

func TestLogDrain_ListedPrivateEndpointIsRefusedForOtherSenders_EVT274(t *testing.T) {
	t.Parallel()
	srv, _ := newDrainAllowlistServer(t, "10.20.0.0/16", "127.0.0.1")

	require.Equal(t, http.StatusCreated, postLogDrain(t, srv, "http://10.20.4.5/push").Code,
		"the drain accepts the listed address")

	for _, endpoint := range []string{"http://10.20.4.5/hook", "http://127.0.0.1/hook"} {
		w := postWebhookSubTo(t, srv, endpoint)
		assert.GreaterOrEqual(t, w.Code, http.StatusBadRequest, "webhook subscription to %s: %s", endpoint, w.Body.String())
		assert.Less(t, w.Code, http.StatusInternalServerError, endpoint)
	}
}
