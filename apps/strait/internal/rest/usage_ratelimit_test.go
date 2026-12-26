package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/ratelimit"
	"strait/internal/usage"
)

func newUsageRLServer(t *testing.T, limits string, cfg *config.Config) *rlTestServer {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	if cfg == nil {
		cfg = &config.Config{}
	}
	ts := newRLTestServer(cfg, ratelimit.NewRedisRateLimiter(client, true))
	parsed, err := usage.ParseLimits(limits)
	require.NoError(t, err)
	svc, err := usage.New(usage.Options{Store: usage.NewMemoryStore(), Limits: parsed})
	require.NoError(t, err)
	ts.server.usageReader = svc
	ts.handler = ts.server.usageHeaders(ts.server.projectRateLimit(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))
	return ts
}

func projectRequest(projectID, apiKeyID string, key *domain.APIKey) *http.Request {
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v2/jobs", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, projectID)
	if apiKeyID != "" {
		ctx = context.WithValue(ctx, ctxAPIKeyIDKey, apiKeyID)
		ctx = context.WithValue(ctx, ctxAuthKeyObjKey, key)
	}
	return req.WithContext(ctx)
}

func statuses(ts *rlTestServer, n int, mk func() *http.Request) []int {
	codes := make([]int, 0, n)
	for range n {
		rr := httptest.NewRecorder()
		ts.handler.ServeHTTP(rr, mk())
		codes = append(codes, rr.Code)
	}
	return codes
}

func TestConfigRateLimit(t *testing.T) {
	t.Parallel()
	ok, limited := http.StatusOK, http.StatusTooManyRequests

	t.Run("REST-106 the project limit from config applies and the global default does not", func(t *testing.T) {
		t.Parallel()
		ts := newUsageRLServer(t,
			`{"projects":{"p1":{"rest_requests_per_minute":2}}}`,
			&config.Config{DefaultAPIKeyRateLimit: 1000, DefaultAPIKeyRateWindowSecs: 60})

		got := statuses(ts, 4, func() *http.Request { return projectRequest("p1", "k1", &domain.APIKey{}) })

		assert.Equal(t, []int{ok, ok, limited, limited}, got)
	})

	t.Run("REST-106 the config limit is shared by every key of the project", func(t *testing.T) {
		t.Parallel()
		ts := newUsageRLServer(t, `{"projects":{"p1":{"rest_requests_per_minute":2}}}`, nil)

		keys := []string{"k1", "k2", "k3"}
		got := make([]int, 0, len(keys))
		for _, key := range keys {
			got = append(got, statuses(ts, 1, func() *http.Request { return projectRequest("p1", key, &domain.APIKey{}) })...)
		}

		assert.Equal(t, []int{ok, ok, limited}, got)
	})

	t.Run("REST-107 a project with no configured limit is not throttled", func(t *testing.T) {
		t.Parallel()
		ts := newUsageRLServer(t, `{"projects":{"other":{"rest_requests_per_minute":1}}}`, nil)

		got := statuses(ts, 5, func() *http.Request { return projectRequest("p1", "k1", &domain.APIKey{}) })
		rr := httptest.NewRecorder()
		ts.handler.ServeHTTP(rr, projectRequest("p1", "k1", &domain.APIKey{}))

		assert.Equal(t, []int{ok, ok, ok, ok, ok}, got)
		assert.Empty(t, rr.Header().Get("X-Ratelimit-Limit"), "no limit means no limit headers")
	})

	t.Run("REST-107 a project with no configured limit is not throttled by a built-in default", func(t *testing.T) {
		t.Parallel()
		// The config a fresh install loads: only the limit of an address is on (see TestLoad_RESTRateLimitDefaults).
		ts := newUsageRLServer(t, `{"projects":{"other":{"rest_requests_per_minute":1}}}`,
			&config.Config{RateLimitRequests: 100, RateLimitWindow: time.Minute, DefaultAPIKeyRateWindowSecs: 60})

		got := statuses(ts, 1500, func() *http.Request { return projectRequest("p1", "k1", &domain.APIKey{}) })

		assert.NotContains(t, got, limited)
	})

	t.Run("REST-107 an instance default in USAGE_LIMITS limits a project with no limit of its own", func(t *testing.T) {
		t.Parallel()
		ts := newUsageRLServer(t, `{"default":{"rest_requests_per_minute":2}}`, nil)

		got := statuses(ts, 3, func() *http.Request { return projectRequest("p1", "k1", &domain.APIKey{}) })

		assert.Equal(t, []int{ok, ok, limited}, got)
	})

	t.Run("REST-108 a key limit above the project limit is capped at the project limit", func(t *testing.T) {
		t.Parallel()
		ts := newUsageRLServer(t, `{"projects":{"p1":{"rest_requests_per_minute":3}}}`, nil)
		key := &domain.APIKey{RateLimitRequests: 100, RateLimitWindowSecs: 60}

		got := statuses(ts, 5, func() *http.Request { return projectRequest("p1", "k1", key) })

		assert.Equal(t, []int{ok, ok, ok, limited, limited}, got)
	})

	t.Run("a key limit below the project limit lowers it for that key only", func(t *testing.T) {
		t.Parallel()
		ts := newUsageRLServer(t, `{"projects":{"p1":{"rest_requests_per_minute":10}}}`, nil)
		tight := &domain.APIKey{RateLimitRequests: 1, RateLimitWindowSecs: 60}

		first := statuses(ts, 2, func() *http.Request { return projectRequest("p1", "tight", tight) })
		other := statuses(ts, 2, func() *http.Request { return projectRequest("p1", "loose", &domain.APIKey{}) })

		assert.Equal(t, []int{ok, limited}, first)
		assert.Equal(t, []int{ok, ok}, other)
	})

	t.Run("the limited response carries the limit headers", func(t *testing.T) {
		t.Parallel()
		ts := newUsageRLServer(t, `{"projects":{"p1":{"rest_requests_per_minute":1}}}`, nil)
		serve := func() *httptest.ResponseRecorder {
			rr := httptest.NewRecorder()
			ts.handler.ServeHTTP(rr, projectRequest("p1", "k1", &domain.APIKey{}))
			return rr
		}
		serve()
		rr := serve()

		require.Equal(t, http.StatusTooManyRequests, rr.Code)
		assert.Equal(t, "1", rr.Header().Get("X-Ratelimit-Limit"))
		assert.Equal(t, "0", rr.Header().Get("X-Ratelimit-Remaining"))
		assert.Equal(t, "60", rr.Header().Get("Retry-After"))
	})
}

func TestUsageHeaders(t *testing.T) {
	t.Parallel()

	t.Run("REST-114 a project with a run limit sees the limit and what is left", func(t *testing.T) {
		t.Parallel()
		ts := newUsageRLServer(t, `{"projects":{"p1":{"runs_per_day":10,"runs_per_month":100}}}`, nil)
		require.NoError(t, mustBe[*usage.Service](t, ts.server.usageReader).Record(t.Context(), nil, "p1", usage.MeterRuns, 7))

		rr := httptest.NewRecorder()
		ts.handler.ServeHTTP(rr, projectRequest("p1", "", nil))

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Equal(t, "runs", rr.Header().Get("X-Strait-Usage-Meter"))
		assert.Equal(t, "10", rr.Header().Get("X-Strait-Usage-Limit"))
		assert.Equal(t, "3", rr.Header().Get("X-Strait-Usage-Remaining"))
		reset, err := strconv.Atoi(rr.Header().Get("X-Strait-Usage-Reset"))
		require.NoError(t, err)
		assert.Positive(t, reset)
		assert.LessOrEqual(t, time.Duration(reset)*time.Second, 24*time.Hour)
		assert.Empty(t, rr.Header().Get("X-Plan"), "no plan header")
	})

	t.Run("REST-114 a project with no run limit gets no usage headers", func(t *testing.T) {
		t.Parallel()
		ts := newUsageRLServer(t, `{"projects":{"p1":{"jobs":5}}}`, nil)

		rr := httptest.NewRecorder()
		ts.handler.ServeHTTP(rr, projectRequest("p1", "", nil))

		require.Equal(t, http.StatusOK, rr.Code)
		for _, h := range []string{"X-Strait-Usage-Meter", "X-Strait-Usage-Limit", "X-Strait-Usage-Remaining", "X-Strait-Usage-Reset"} {
			assert.Empty(t, rr.Header().Get(h), h)
		}
	})

	t.Run("a usage read failure leaves the headers off and the request alone", func(t *testing.T) {
		t.Parallel()
		store := usage.NewMemoryStore()
		store.FailWith(assert.AnError)
		parsed, err := usage.ParseLimits(`{"projects":{"p1":{"runs_per_day":10}}}`)
		require.NoError(t, err)
		svc, err := usage.New(usage.Options{Store: store, Limits: parsed})
		require.NoError(t, err)
		s := &Server{config: &config.Config{}, usageReader: svc}
		h := s.usageHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))

		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, projectRequest("p1", "", nil))

		assert.Equal(t, http.StatusOK, rr.Code)
		assert.Empty(t, rr.Header().Get("X-Strait-Usage-Limit"))
	})
}
