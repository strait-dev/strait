package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/health"
)

func TestHandleHealth_PublicFields_REST135(t *testing.T) {
	t.Parallel()
	s := &Server{
		version:   "v1.2.3",
		startedAt: time.Now().Add(-10 * time.Second),
		config:    &config.Config{InternalSecret: "test-secret"},
	}

	rr := httptest.NewRecorder()
	s.handleHealth(rr, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil))
	require.Equal(t, http.StatusOK,
		rr.Code)

	var resp map[string]any
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&resp))
	assert.Equal(
		t, "ok", resp["status"])
	assert.Equal(
		t, "v1.2.3", resp["version"])

	if _, exists := resp["timestamp"]; !exists {
		assert.Fail(t,

			"expected timestamp in public health response")
	}
	if _, exists := resp["edition"]; exists {
		assert.Fail(t,

			"public health should not expose edition (internal only)")
	}
	if _, exists := resp["uptime_seconds"]; exists {
		assert.Fail(t,

			"public health should not expose uptime_seconds")
	}
	if _, exists := resp["subsystems"]; exists {
		assert.Fail(t,

			"public health should not expose subsystems")
	}
}

func TestHandleHealth_InternalSecret_ShowsDetails_REST136(t *testing.T) {
	t.Parallel()
	reg := health.NewRegistry()
	reg.Register(health.NewChecker("database", func(_ context.Context) error { return nil }))
	reg.Register(health.NewChecker("redis", func(_ context.Context) error { return nil }))

	s := &Server{
		version:       "dev",
		startedAt:     time.Now().Add(-10 * time.Second),
		config:        &config.Config{InternalSecret: "test-secret"},
		healthSampler: sampled(t, reg),
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil)
	req.Header.Set("X-Internal-Secret", "test-secret")
	rr := httptest.NewRecorder()
	s.handleHealth(rr, req)

	var resp map[string]any
	_ = json.NewDecoder(rr.Body).Decode(&resp)
	_, hasEdition := resp["edition"]
	assert.False(t, hasEdition, "health no longer reports an edition")

	uptime, ok := resp["uptime_seconds"].(float64)
	assert.False(
		t, !ok || uptime <
			10)

	subsystems, ok := resp["subsystems"].(map[string]any)
	require.True(
		t, ok)
	assert.Equal(
		t, "up", subsystems["database"])
	assert.Equal(
		t, "up", subsystems["redis"])
}

func TestHandleHealth_WrongSecret_NoDetails(t *testing.T) {
	t.Parallel()
	reg := health.NewRegistry()
	reg.Register(health.NewChecker("database", func(_ context.Context) error { return nil }))

	s := &Server{
		version:       "dev",
		startedAt:     time.Now(),
		config:        &config.Config{InternalSecret: "real-secret"},
		healthSampler: sampled(t, reg),
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil)
	req.Header.Set("X-Internal-Secret", "wrong-secret")
	rr := httptest.NewRecorder()
	s.handleHealth(rr, req)

	var resp map[string]any
	_ = json.NewDecoder(rr.Body).Decode(&resp)

	if _, exists := resp["subsystems"]; exists {
		assert.Fail(t,

			"wrong secret should not expose subsystems")
	}
	if _, exists := resp["uptime_seconds"]; exists {
		assert.Fail(t,

			"wrong secret should not expose uptime")
	}
}

func TestHandleHealth_NoRegistry_NoSubsystems(t *testing.T) {
	t.Parallel()
	s := &Server{
		version:   "dev",
		startedAt: time.Now(),
		config:    &config.Config{InternalSecret: "test-secret"},
	}

	rr := httptest.NewRecorder()
	s.handleHealth(rr, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil))

	var resp map[string]any
	_ = json.NewDecoder(rr.Body).Decode(&resp)

	if _, exists := resp["subsystems"]; exists {
		assert.Fail(t,

			"expected no subsystems key when registry is nil")
	}
}

// Regression: /health/ready must not leak subsystem inventory to
// unauthenticated callers. The ready probe is reachable from any
// network position (it is a load-balancer health check) and must
// never reveal "database vs redis vs clickhouse went down" to
// fingerprinters.

func TestHealthEndpoints_LockOutWrongInternalSecrets(t *testing.T) {
	t.Parallel()

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "real-health-secret",
			JWTSigningKey:       testJWTSigningKey,
			MaxBulkTriggerItems: 500,
		},
		Store:       &APIStoreMock{},
		Queue:       &mockQueue{},
		RedisClient: rdb,
	})
	closeOnCleanup(t, srv)

	request := func(path, secret string) int {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
		r.RemoteAddr = "203.0.113.77:1234"
		if secret != "" {
			r.Header.Set("X-Internal-Secret", secret)
		}
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		return w.Code
	}

	for range 10 {
		require.Equal(t, http.StatusOK, request("/health", "wrong-secret"))
	}
	require.Equal(t, http.StatusTooManyRequests, request("/health", "wrong-secret"))
	require.Equal(t, http.StatusTooManyRequests, request("/health/ready", "wrong-secret"))
	require.Equal(t, http.StatusOK, request("/health", ""), "public probes stay available without a secret")
	require.Equal(t, http.StatusOK, request("/health/ready", ""))
}

func TestHandleHealthReady_PublicHidesSubsystems(t *testing.T) {
	t.Parallel()
	reg := health.NewRegistry()
	reg.Register(health.NewChecker("database", func(_ context.Context) error { return nil }))
	reg.Register(health.NewChecker("redis", func(_ context.Context) error { return errors.New("redis is down") }))

	s := &Server{
		version:       "dev",
		startedAt:     time.Now(),
		config:        &config.Config{InternalSecret: "real-secret"},
		healthSampler: sampled(t, reg),
	}

	rr := httptest.NewRecorder()
	s.handleHealthReady(rr, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health/ready", nil))

	body := rr.Body.String()
	require.False(t, rr.Code != http.
		StatusServiceUnavailable &&
		rr.Code != http.
			StatusOK,
	)

	for _, leak := range []string{"database", "redis", "components", "redis is down", "connection refused"} {
		if contains := func() bool {
			for i := 0; i+len(leak) <= len(body); i++ {
				if body[i:i+len(leak)] == leak {
					return true
				}
			}
			return false
		}(); contains {
			assert.Failf(t, "test failure",

				"/health/ready leaked %q to unauthenticated caller: %s", leak, body)
		}
	}
}

func TestHandleHealthReady_InternalSecretShowsDetails(t *testing.T) {
	t.Parallel()
	reg := health.NewRegistry()
	reg.Register(health.NewChecker("database", func(_ context.Context) error { return nil }))
	reg.Register(health.NewChecker("redis", func(_ context.Context) error { return errors.New("redis is down") }))

	s := &Server{
		version:       "dev",
		startedAt:     time.Now(),
		config:        &config.Config{InternalSecret: "real-secret"},
		healthSampler: sampled(t, reg),
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health/ready", nil)
	req.Header.Set("X-Internal-Secret", "real-secret")
	rr := httptest.NewRecorder()
	s.handleHealthReady(rr, req)

	body := rr.Body.String()
	// With auth, subsystem detail must be present so operators can debug.
	for _, want := range []string{"database", "redis"} {
		found := false
		for i := 0; i+len(want) <= len(body); i++ {
			if body[i:i+len(want)] == want {
				found = true
				break
			}
		}
		assert.True(t,
			found)
	}
}

func TestHandleHealth_DegradedSubsystem_REST137(t *testing.T) {
	t.Parallel()
	reg := health.NewRegistry()
	reg.Register(health.NewChecker("database", func(_ context.Context) error { return nil }))
	reg.Register(health.NewChecker("redis", func(_ context.Context) error { return errors.New("connection refused") }))

	s := &Server{
		version:       "dev",
		startedAt:     time.Now(),
		config:        &config.Config{InternalSecret: "test-secret"},
		healthSampler: sampled(t, reg),
	}

	rr := httptest.NewRecorder()
	s.handleHealth(rr, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil))
	require.Equal(t, http.StatusOK,
		rr.Code)

	var resp map[string]any
	_ = json.NewDecoder(rr.Body).Decode(&resp)
	assert.NotEqual(t, "ok", resp["status"])
}

// sampled returns a sampler of reg that has taken one sample.
func sampled(t *testing.T, reg *health.Registry) *health.Sampler {
	t.Helper()
	sampler := health.NewSampler(reg, health.SamplerConfig{Interval: time.Hour})
	sampler.Sample(t.Context())
	return sampler
}

func TestREST169_AProbeDoesNotWaitForADependency(t *testing.T) {
	t.Parallel()
	hung := health.NewRegistry()
	var calls atomic.Int64
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	hung.Register(health.NewChecker("database", func(context.Context) error {
		calls.Add(1)
		<-release
		return nil
	}))
	server := func() *Server {
		return &Server{
			config:        &config.Config{},
			healthSampler: health.NewSampler(hung, health.SamplerConfig{Timeout: 50 * time.Millisecond}),
		}
	}
	probe := func(handler http.HandlerFunc) (int, time.Duration) {
		rr := httptest.NewRecorder()
		start := time.Now()
		handler(rr, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/probe", nil))
		return rr.Code, time.Since(start)
	}

	t.Run("REST-169 liveness answers without running a check", func(t *testing.T) {
		t.Parallel()

		code, took := probe(server().handleHealth)

		assert.Equal(t, http.StatusOK, code)
		assert.Less(t, took, 50*time.Millisecond)
		assert.Zero(t, calls.Load())
	})

	t.Run("REST-169 readiness gives up at its deadline", func(t *testing.T) {
		t.Parallel()

		code, took := probe(server().handleHealthReady)

		assert.Equal(t, http.StatusServiceUnavailable, code)
		assert.Less(t, took, time.Second)
		assert.Zero(t, calls.Load(), "only the sampler runs checks")
	})
}

// CLI-010: GET /health names the version of the API and the oldest CLI that works with the server, as
// major.minor.patch strings, beside the fields it had before.
func TestCLI010_HealthNamesTheAPIAndTheOldestCLI(t *testing.T) {
	t.Parallel()
	s := &Server{version: "v1.2.3", startedAt: time.Now(), config: &config.Config{InternalSecret: "test-secret"}}

	rr := httptest.NewRecorder()
	s.handleHealth(rr, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil))
	require.Equal(t, http.StatusOK, rr.Code)

	var resp map[string]any
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&resp))
	assert.Equal(t, "2.0.0", resp["api_version"])
	assert.Equal(t, "0.2.0", resp["min_cli_version"])
	assert.Equal(t, "ok", resp["status"])
	assert.Equal(t, "v1.2.3", resp["version"])
	assert.Contains(t, resp, "timestamp")
}
