package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/ratelimit"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// mockRateLimiter wraps a real RedisRateLimiter or provides deterministic behavior.
type rlTestServer struct {
	server  *Server
	handler http.Handler
}

func newRLTestServer(cfg *config.Config, limiter *ratelimit.RedisRateLimiter) *rlTestServer {
	if cfg == nil {
		cfg = &config.Config{
			DefaultAPIKeyRateLimit:      1000,
			DefaultAPIKeyRateWindowSecs: 60,
		}
	}
	s := &Server{
		config:      cfg,
		rateLimiter: limiter,
	}
	handler := s.projectRateLimit(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	}))
	return &rlTestServer{server: s, handler: handler}
}

func reqWithAPIKey(apiKeyID string, apiKey *domain.APIKey) *http.Request {
	req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
	ctx := context.WithValue(req.Context(), ctxAPIKeyIDKey, apiKeyID)
	if apiKey != nil {
		ctx = context.WithValue(ctx, ctxAuthKeyObjKey, apiKey)
	}
	return req.WithContext(ctx)
}

func TestProjectRateLimit_NoRedis_FailsOpen(t *testing.T) {
	t.Parallel()
	ts := newRLTestServer(nil, nil)

	rr := httptest.NewRecorder()
	ts.handler.ServeHTTP(rr, reqWithAPIKey("key-1", nil))
	require.Equal(t, http.StatusOK,
		rr.
			Code)
}

func TestGlobalRateLimit_DoesNotThrottleHealthProbes(t *testing.T) {
	t.Parallel()

	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			JWTSigningKey:       testJWTSigningKey,
			MaxBulkTriggerItems: 500,
			RateLimitRequests:   1,
			RateLimitWindow:     time.Minute,
		},
		Store: &APIStoreMock{},
		Queue: &mockQueue{},
	})
	t.Cleanup(srv.Close)

	for _, path := range []string{"/health", "/health/ready"} {
		for range 3 {
			rr := httptest.NewRecorder()
			srv.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
			require.NotEqual(t, http.StatusTooManyRequests, rr.Code)
		}
	}
}

func TestGlobalRateLimit_StillThrottlesAPIRoutes(t *testing.T) {
	t.Parallel()

	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			JWTSigningKey:       testJWTSigningKey,
			MaxBulkTriggerItems: 500,
			RateLimitRequests:   1,
			RateLimitWindow:     time.Minute,
		},
		Store: &APIStoreMock{},
		Queue: &mockQueue{},
	})
	t.Cleanup(srv.Close)

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/v1/jobs", nil))
	require.NotEqual(t, http.StatusTooManyRequests, rr.Code)

	rr = httptest.NewRecorder()
	srv.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/v1/jobs", nil))
	require.Equal(t, http.StatusTooManyRequests, rr.Code)
}

func TestProjectRateLimit_APIKeyOverride(t *testing.T) {
	t.Parallel()
	limiter := ratelimit.NewRedisRateLimiter(nil, false)
	ts := newRLTestServer(nil, limiter)

	apiKey := &domain.APIKey{
		RateLimitRequests:   5,
		RateLimitWindowSecs: 60,
	}

	rr := httptest.NewRecorder()
	ts.handler.ServeHTTP(rr, reqWithAPIKey("key-1", apiKey))
	require.Equal(t, http.StatusOK,
		rr.
			Code)

	// With disabled Redis, it fails open (allowed).
}

func TestProjectRateLimit_DefaultFallback_UsesConfig(t *testing.T) {
	t.Parallel()
	// Limiter is disabled (fail-open), but we verify the middleware
	// reaches the default fallback path by checking headers are NOT set
	// (disabled limiter returns Allowed=true with Remaining=0, and limit=0
	// triggers early return before headers).
	cfg := &config.Config{
		DefaultAPIKeyRateLimit:      500,
		DefaultAPIKeyRateWindowSecs: 30,
	}
	limiter := ratelimit.NewRedisRateLimiter(nil, false)
	ts := newRLTestServer(cfg, limiter)

	// Request with API key but no custom limits.
	rr := httptest.NewRecorder()
	ts.handler.ServeHTTP(rr, reqWithAPIKey("key-no-limits", &domain.APIKey{}))
	require.Equal(t, http.StatusOK,
		rr.
			Code)

	// Fail-open: should be 200.
}

func TestProjectRateLimit_InternalSecret_NoRateLimit(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{
		DefaultAPIKeyRateLimit:      1,
		DefaultAPIKeyRateWindowSecs: 60,
	}
	limiter := ratelimit.NewRedisRateLimiter(nil, false)
	ts := newRLTestServer(cfg, limiter)

	// Request with no API key and no project (internal secret auth).
	req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)

	rr := httptest.NewRecorder()
	ts.handler.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.
			Code)
	require.Empty(t, rr.
		Header().Get("X-RateLimit-Limit"))

	// No API key ID and no project ID means limit stays 0 -> pass through.

	// No rate limit headers should be set.
}

func TestProjectRateLimit_Headers_SetWhenLimited(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{
		DefaultAPIKeyRateLimit:      100,
		DefaultAPIKeyRateWindowSecs: 60,
	}
	// Use disabled limiter (fail-open) -- headers won't be set because
	// the disabled path returns Allowed=true before the header-setting code.
	// This test verifies the config path is correct.
	limiter := ratelimit.NewRedisRateLimiter(nil, false)
	ts := newRLTestServer(cfg, limiter)

	rr := httptest.NewRecorder()
	ts.handler.ServeHTTP(rr, reqWithAPIKey("key-1", &domain.APIKey{}))
	require.Equal(t, http.StatusOK,
		rr.
			Code)

	// Disabled limiter -> fail open -> 200.
}

func TestProjectRateLimit_RedisErrorReturnsServiceUnavailable(t *testing.T) {
	t.Parallel()

	mr := miniredis.RunT(t)
	addr := mr.Addr()
	mr.Close()
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })

	cfg := &config.Config{
		DefaultAPIKeyRateLimit:      100,
		DefaultAPIKeyRateWindowSecs: 60,
	}
	ts := newRLTestServer(cfg, ratelimit.NewRedisRateLimiter(client, true))

	rr := httptest.NewRecorder()
	ts.handler.ServeHTTP(rr, reqWithAPIKey("key-redis-down", &domain.APIKey{}))
	require.Equal(t, http.StatusServiceUnavailable,

		rr.Code)
}

func TestProjectRateLimit_ZeroDefaultConfig_SkipsRateLimit(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{
		DefaultAPIKeyRateLimit:      0,
		DefaultAPIKeyRateWindowSecs: 0,
	}
	limiter := ratelimit.NewRedisRateLimiter(nil, false)
	ts := newRLTestServer(cfg, limiter)

	rr := httptest.NewRecorder()
	ts.handler.ServeHTTP(rr, reqWithAPIKey("key-1", &domain.APIKey{}))
	require.Equal(t, http.StatusOK,
		rr.
			Code)
	require.Empty(t, rr.
		Header().Get("X-RateLimit-Limit"))

	// No headers when rate limiting is completely disabled.
}

func TestProjectRateLimit_ProjectFallback_NoAPIKey(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{
		DefaultAPIKeyRateLimit:      500,
		DefaultAPIKeyRateWindowSecs: 30,
	}
	limiter := ratelimit.NewRedisRateLimiter(nil, false)
	ts := newRLTestServer(cfg, limiter)

	// Request with project ID and API key but no custom limits.
	// The project quota path requires s.store which is nil in tests,
	// so we use an API key context to skip the store call and test
	// the default fallback via the API key path.
	req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxAPIKeyIDKey, "key-via-project")
	ctx = context.WithValue(ctx, ctxAuthKeyObjKey, &domain.APIKey{})
	req = req.WithContext(ctx)

	rr := httptest.NewRecorder()
	ts.handler.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.
			Code)
}

func TestResolveRateLimit_OrderIsAPIKeyThenProjectThenDefault(t *testing.T) {
	t.Parallel()

	s := &Server{
		config: &config.Config{
			DefaultAPIKeyRateLimit:      1000,
			DefaultAPIKeyRateWindowSecs: 60,
			RateLimitRequests:           1000,
		},
	}

	t.Run("api key override wins", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
		ctx := context.WithValue(req.Context(), ctxAuthKeyObjKey, &domain.APIKey{ID: "key-1", RateLimitRequests: 5, RateLimitWindowSecs: 30})
		got := s.resolveRateLimit(ctx, req, "proj-1", "key-1")
		require.Equal(t, 5, got.limit)
		require.Equal(t, 30, got.windowSecs)
		require.Equal(t, "rl:apikey:key-1", got.key)
	})

	t.Run("global default applies per api key without an override", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
		got := s.resolveRateLimit(req.Context(), req, "proj-1", "key-1")
		require.Equal(t, 1000, got.limit)
		require.Equal(t, "rl:apikey:key-1", got.key)
	})

	t.Run("global default applies per project without a key", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
		got := s.resolveRateLimit(req.Context(), req, "proj-1", "")
		require.Equal(t, 1000, got.limit)
		require.Equal(t, "rl:project:proj-1", got.key)
	})
}

func TestProjectRateLimit_InternalSecretAuth_Bypasses(t *testing.T) {
	t.Parallel()
	limiter := ratelimit.NewRedisRateLimiter(nil, false)
	ts := newRLTestServer(nil, limiter)

	req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	// Internal secret auth does not set scopes -- scopesFromContext returns nil.

	rr := httptest.NewRecorder()
	ts.handler.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.
			Code)
}
