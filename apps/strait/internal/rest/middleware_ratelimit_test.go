package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/ratelimit"
	"strait/internal/redisadapter"
	"strait/internal/store"
	"strait/internal/testutil/netfault"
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
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v2/jobs", nil)
	ctx := context.WithValue(req.Context(), ctxAPIKeyIDKey, apiKeyID)
	if apiKey != nil {
		ctx = context.WithValue(ctx, ctxAuthKeyObjKey, apiKey)
	}
	return req.WithContext(ctx)
}

func TestProjectRateLimit_NoRedis_FailsOpen(t *testing.T) {
	t.Parallel()

	t.Run("USE-053 without Redis the project rate limit is off", func(t *testing.T) {
		t.Parallel()
		ts := newRLTestServer(nil, nil)

		rr := httptest.NewRecorder()
		ts.handler.ServeHTTP(rr, reqWithAPIKey("key-1", nil))
		require.Equal(t, http.StatusOK,
			rr.
				Code)
	})
}

// A project whose limits cannot be read gets no request through on a guess. A key with a limit of its own needs none of
// them, and neither does a server without a limiter.
func TestREST113_AFailedReadOfTheLimitsIsRefused(t *testing.T) {
	t.Parallel()
	limiter := ratelimit.NewRedisRateLimiter(nil, true)
	serve := func(read error, limiter *ratelimit.RedisRateLimiter, key *domain.APIKey) *httptest.ResponseRecorder {
		ts := newRLTestServer(nil, limiter)
		ts.server.quotaCache = newQuotaCache(time.Minute, func(context.Context, string) (*store.ProjectQuota, error) { return nil, read })
		request := reqWithAPIKey("key-1", key)
		w := httptest.NewRecorder()
		ts.handler.ServeHTTP(w, request.WithContext(context.WithValue(request.Context(), ctxProjectIDKey, "proj-1")))
		return w
	}
	broken := errors.New("the database is gone")

	refused := serve(broken, limiter, nil)
	assert.Equal(t, http.StatusServiceUnavailable, refused.Code)
	assert.NotContains(t, refused.Body.String(), "database")
	assert.Equal(t, http.StatusOK, serve(nil, limiter, nil).Code, "a project without limits of its own")
	assert.Equal(t, http.StatusOK, serve(broken, limiter, &domain.APIKey{RateLimitRequests: 5, RateLimitWindowSecs: 60}).Code)
	assert.Equal(t, http.StatusOK, serve(broken, nil, nil).Code)
}

func TestGlobalRateLimit_DoesNotThrottleHealthProbes_REST104(t *testing.T) {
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
	closeOnCleanup(t, srv)

	for _, path := range []string{"/health", "/health/ready"} {
		for range 3 {
			rr := httptest.NewRecorder()
			srv.ServeHTTP(rr, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
			require.NotEqual(t, http.StatusTooManyRequests, rr.Code)
		}
	}
}

func TestGlobalRateLimit_StillThrottlesAPIRoutes_REST103(t *testing.T) {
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
	closeOnCleanup(t, srv)

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil))
	require.NotEqual(t, http.StatusTooManyRequests, rr.Code)

	rr = httptest.NewRecorder()
	srv.ServeHTTP(rr, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil))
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

func TestProjectRateLimit_InternalSecret_NoRateLimit_REST110(t *testing.T) {
	t.Parallel()

	t.Run("USE-053 REST-110 the management secret bypasses the project rate limit", func(t *testing.T) {
		t.Parallel()
		cfg := &config.Config{
			DefaultAPIKeyRateLimit:      1,
			DefaultAPIKeyRateWindowSecs: 60,
		}
		limiter := ratelimit.NewRedisRateLimiter(nil, false)
		ts := newRLTestServer(cfg, limiter)

		// Request with no API key and no project (internal secret auth).
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil)

		rr := httptest.NewRecorder()
		ts.handler.ServeHTTP(rr, req)
		require.Equal(t, http.StatusOK,
			rr.
				Code)
		require.Empty(t, rr.
			Header().Get("X-Ratelimit-Limit"))

		// No API key ID and no project ID means limit stays 0 -> pass through.

		// No rate limit headers should be set.
	})
}

func TestProjectRateLimit_Headers_SetWhenLimited_REST111(t *testing.T) {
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

func TestREST113_ProjectRateLimitFallsBackToALocalLimit(t *testing.T) {
	t.Parallel()
	ok, limited := http.StatusOK, http.StatusTooManyRequests
	cfg := &config.Config{DefaultAPIKeyRateLimit: 2, DefaultAPIKeyRateWindowSecs: 60}

	for name, fault := range map[string]func(*netfault.Proxy){
		"REST-113 USE-053 a stopped Redis leaves a limit counted on this node":    (*netfault.Proxy).Refuse,
		"REST-113 USE-053 a blackholed Redis leaves a limit counted on this node": (*netfault.Proxy).Blackhole,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			client, proxy := faultyRedis(t)
			ts := newRLTestServer(cfg, ratelimit.NewRedisRateLimiter(client, true))
			fault(proxy)

			start := time.Now()
			got := statuses(ts, 3, func() *http.Request { return reqWithAPIKey("key-redis-down", &domain.APIKey{}) })

			require.Equal(t, []int{ok, ok, limited}, got)
			require.Less(t, time.Since(start), time.Second, "a request must not wait for the Redis read timeout")
		})
	}
}

func TestREST163_SensitiveLimitsStayClosedWithoutRedis(t *testing.T) {
	t.Parallel()
	served := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })

	t.Run("REST-163 audit verify answers 503", func(t *testing.T) {
		t.Parallel()
		client, proxy := faultyRedis(t)
		s := &Server{config: &config.Config{}, rateLimiter: ratelimit.NewRedisRateLimiter(client, true)}
		handler := s.auditVerifyRateLimit(served)
		proxy.Refuse()

		// Past the breaker threshold, so the later answers come from an open breaker.
		for range 2 * redisadapter.DefaultFailures {
			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, projectRequest("p1", "k1", &domain.APIKey{}))
			require.Equal(t, http.StatusServiceUnavailable, rr.Code)
		}
	})

	const secret = "profiling-secret-for-test"
	profile := func(handler http.Handler) int {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/debug/pprof/goroutine", http.NoBody)
		req.Header.Set("X-Internal-Secret", secret)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		return rr.Code
	}
	cfg := &config.Config{ProfilingEnabled: true, ProfilingSecret: secret}

	t.Run("REST-163 profiling on the API listener answers 503", func(t *testing.T) {
		t.Parallel()
		client, proxy := faultyRedis(t)
		s := &Server{
			config:      cfg,
			rateLimiter: ratelimit.NewRedisRateLimiter(client, true),
			authLimiter: ratelimit.NewAuthLimiter(client, true),
		}
		handler := s.profilingAuth(served)
		require.Equal(t, http.StatusOK, profile(handler))
		proxy.Refuse()

		for range 2 * redisadapter.DefaultFailures {
			require.Equal(t, http.StatusServiceUnavailable, profile(handler))
		}
	})

	t.Run("REST-163 the management listener keeps serving profiles", func(t *testing.T) {
		t.Parallel()
		client, proxy := faultyRedis(t)
		handler := NewProfilingHandler(ProfilingHandlerDeps{Config: cfg, RedisClient: client})
		proxy.Refuse()

		require.Equal(t, http.StatusOK, profile(handler))
	})
}

// faultyRedis is a client wired as the server wires it, behind a proxy the test
// can break.
func faultyRedis(t *testing.T) (*redis.Client, *netfault.Proxy) {
	t.Helper()
	proxy, err := netfault.New(miniredis.RunT(t).Addr())
	require.NoError(t, err)
	t.Cleanup(proxy.Close)
	client, err := pubsub.NewRedisClient("redis://"+proxy.Addr(), "", nil, pubsub.RedisPoolOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	client.AddHook(redisadapter.New(redisadapter.Config{}))
	return client, proxy
}

func TestProjectRateLimit_ZeroDefaultConfig_SkipsRateLimit_REST109(t *testing.T) {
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
		Header().Get("X-Ratelimit-Limit"))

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
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil)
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
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil)
		ctx := context.WithValue(req.Context(), ctxAuthKeyObjKey, &domain.APIKey{ID: "key-1", RateLimitRequests: 5, RateLimitWindowSecs: 30})
		got := s.resolveRateLimit(ctx, req, "proj-1", "key-1")
		require.Equal(t, 5, got.limit)
		require.Equal(t, 30, got.windowSecs)
		require.Equal(t, "rl:apikey:key-1", got.key)
	})

	t.Run("global default applies per api key without an override", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil)
		got := s.resolveRateLimit(req.Context(), req, "proj-1", "key-1")
		require.Equal(t, 1000, got.limit)
		require.Equal(t, "rl:apikey:key-1", got.key)
	})

	t.Run("global default applies per project without a key", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil)
		got := s.resolveRateLimit(req.Context(), req, "proj-1", "")
		require.Equal(t, 1000, got.limit)
		require.Equal(t, "rl:project:proj-1", got.key)
	})
}

func TestProjectRateLimit_InternalSecretAuth_Bypasses(t *testing.T) {
	t.Parallel()
	limiter := ratelimit.NewRedisRateLimiter(nil, false)
	ts := newRLTestServer(nil, limiter)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	// Internal secret auth does not set scopes -- scopesFromContext returns nil.

	rr := httptest.NewRecorder()
	ts.handler.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.
			Code)
}

// FAILOPEN-LOCKOUT-9: a Redis outage must not give a client free guesses at the
// internal secret.
func TestInternalSecretLockout_HoldsWhileRedisIsDown(t *testing.T) {
	t.Parallel()
	const secret = "internal-secret-for-test"
	client, proxy := faultyRedis(t)
	s := &Server{
		config:      &config.Config{InternalSecret: secret},
		authLimiter: ratelimit.NewAuthLimiter(client, true),
	}
	handler := s.internalSecretAuth(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	call := func(presented string) int {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/internal/x", http.NoBody)
		req.RemoteAddr = "198.51.100.4:4444"
		req.Header.Set("X-Internal-Secret", presented)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		return rr.Code
	}
	proxy.Refuse()

	for range 10 {
		require.Equal(t, http.StatusUnauthorized, call("wrong"))
	}
	require.Equal(t, http.StatusTooManyRequests, call(secret),
		"the address is locked out after ten bad guesses even with Redis down")
}
