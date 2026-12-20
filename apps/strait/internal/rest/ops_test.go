package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/health"
)

const opsSecret = "ops-internal-secret"

func newOpsHandlerForTest(t *testing.T, client *redis.Client, databaseErr error) *OpsHandler {
	t.Helper()
	registry := health.NewRegistry()
	registry.Register(health.NewChecker("database", func(context.Context) error { return databaseErr }))
	h := NewOpsHandler(OpsHandlerDeps{
		Config:         &config.Config{InternalSecret: opsSecret, HealthSampleInterval: time.Hour, HealthCheckTimeout: time.Second},
		HealthRegistry: registry,
		MetricsHandler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("strait_queue_depth 1"))
		}),
		RedisClient: client,
	})
	t.Cleanup(h.Close)
	return h
}

func callOps(h http.Handler, method, path, secret string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, http.NoBody)
	req.RemoteAddr = "198.51.100.7:4444"
	if secret != "" {
		req.Header.Set("X-Internal-Secret", secret)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func TestWRK218_OpsReadiness(t *testing.T) {
	t.Parallel()

	t.Run("starting, serving, draining", func(t *testing.T) {
		t.Parallel()
		h := newOpsHandlerForTest(t, nil, nil)
		check := func(status int, says string) {
			t.Helper()
			rr := callOps(h, http.MethodGet, "/readyz", "")
			assert.Equal(t, status, rr.Code)
			assert.JSONEq(t, `{"status":"`+says+`"}`, rr.Body.String())
			assert.Equal(t, http.StatusOK, callOps(h, http.MethodGet, "/livez", "").Code, "alive while %s", says)
		}
		check(http.StatusServiceUnavailable, "starting")
		h.SetReady()
		check(http.StatusOK, "ready")
		h.Drain()
		check(http.StatusServiceUnavailable, "draining")
		h.SetReady()
		check(http.StatusServiceUnavailable, "draining")
	})

	t.Run("a drain that starts before the start ends wins", func(t *testing.T) {
		t.Parallel()
		h := newOpsHandlerForTest(t, nil, nil)
		h.Drain()
		h.SetReady()
		assert.Equal(t, http.StatusServiceUnavailable, callOps(h, http.MethodGet, "/readyz", "").Code)
	})

	t.Run("a lost database refuses traffic, keeps the process and names itself only to the operator", func(t *testing.T) {
		t.Parallel()
		h := newOpsHandlerForTest(t, nil, errors.New("connection refused by 10.0.0.9"))
		h.SetReady()
		public := callOps(h, http.MethodGet, "/readyz", "")
		assert.Equal(t, http.StatusServiceUnavailable, public.Code)
		assert.JSONEq(t, `{"status":"not_ready"}`, public.Body.String())
		assert.JSONEq(t, `{"status":"not_ready"}`, callOps(h, http.MethodGet, "/readyz", "wrong").Body.String())
		assert.Contains(t, callOps(h, http.MethodGet, "/readyz", opsSecret).Body.String(), "database")

		live := callOps(h, http.MethodGet, "/livez", "")
		assert.Equal(t, http.StatusOK, live.Code)
		assert.JSONEq(t, `{"status":"ok"}`, live.Body.String())
	})
}

// The metrics name queues and load, so the ops listener asks for the same secret
// as the API does, with the same lockout.
func TestWRK218_OpsMetricsNeedTheInternalSecret(t *testing.T) {
	t.Parallel()
	client, _ := faultyRedis(t)
	h := newOpsHandlerForTest(t, client, nil)
	h.SetReady()

	assert.Equal(t, http.StatusUnauthorized, callOps(h, http.MethodGet, "/metrics", "").Code)
	allowed := callOps(h, http.MethodGet, "/metrics", opsSecret)
	require.Equal(t, http.StatusOK, allowed.Code)
	assert.Equal(t, "strait_queue_depth 1", allowed.Body.String())
	// A caller that names an actor reaches no actor store: there is none here.
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", http.NoBody)
	req.Header.Set("X-Internal-Secret", opsSecret)
	req.Header.Set("X-Actor-Id", "user-1")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	assert.Equal(t, http.StatusOK, rr.Code)

	for range 10 {
		require.Equal(t, http.StatusUnauthorized, callOps(h, http.MethodGet, "/metrics", "wrong").Code)
	}
	assert.Equal(t, http.StatusTooManyRequests, callOps(h, http.MethodGet, "/metrics", opsSecret).Code, "locked out")
	assert.Equal(t, http.StatusOK, callOps(h, http.MethodGet, "/readyz", "").Code, "a lockout does not touch the probes")
}

func TestWRK218_OpsServesNothingElse(t *testing.T) {
	t.Parallel()
	h := newOpsHandlerForTest(t, nil, nil)
	h.SetReady()
	for _, path := range []string{"/", "/health", "/v2/runs", "/debug/pprof/profile", "/reference/openapi.json"} {
		assert.Equal(t, http.StatusNotFound, callOps(h, http.MethodGet, path, opsSecret).Code, path)
	}
	assert.Equal(t, http.StatusMethodNotAllowed, callOps(h, http.MethodPost, "/metrics", opsSecret).Code)
}
