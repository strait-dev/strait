package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-chi/chi/v5"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	straitcrypto "strait/internal/crypto"
	"strait/internal/ratelimit"
	"strait/internal/usage"
	"strait/internal/workflows"
)

// countingStepStore answers every save and read with an empty reply and counts the requests that reached it.
type countingStepStore struct{ reached atomic.Int64 }

func (c *countingStepStore) Save(context.Context, workflows.Caller, *workflows.SaveRequest) (*workflows.SaveReply, error) {
	c.reached.Add(1)
	return &workflows.SaveReply{}, nil
}

func (c *countingStepStore) ReadSteps(context.Context, workflows.Caller, string, *int) (*workflows.StepsPage, error) {
	c.reached.Add(1)
	return &workflows.StepsPage{}, nil
}

type stepLimitFixture struct {
	router http.Handler
	store  *countingStepStore
}

func newStepLimitFixture(t *testing.T, limits string, cfg *config.Config) *stepLimitFixture {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	parsed, err := usage.ParseLimits(limits)
	require.NoError(t, err)
	svc, err := usage.New(usage.Options{Store: usage.NewMemoryStore(), Limits: parsed})
	require.NoError(t, err)
	s := &Server{config: cfg, rateLimiter: ratelimit.NewRedisRateLimiter(client, true), usageReader: svc}
	store := &countingStepStore{}
	s.SetWorkflowStepRoutes(workflows.NewStepRoutes(store, testSigningKey))
	router := chi.NewRouter()
	router.Post("/sdk/v1/runs/{runID}/steps", s.workflowSteps.Save)
	router.Get("/sdk/v1/runs/{runID}/steps", s.workflowSteps.Read)
	return &stepLimitFixture{router: router, store: store}
}

func callTokenOf(t *testing.T, runID, projectID string) string {
	t.Helper()
	now := time.Now()
	claims := workflows.CallToken{RunTokenClaims: straitcrypto.RunTokenClaims{Attempt: 1, Claim: 1}, ProjectID: projectID, EnvironmentID: "env"}
	claims.Subject = runID
	token, err := workflows.SignCallToken(testSigningKey, claims, now, now.Add(time.Minute))
	require.NoError(t, err)
	return token
}

func (f *stepLimitFixture) send(t *testing.T, method, runID, token string) *httptest.ResponseRecorder {
	t.Helper()
	body := ""
	if method == http.MethodPost {
		body = `{"steps":[{"name":"a","type":"run","state":"done","attempt":1,"result":1}]}`
	}
	req := httptest.NewRequestWithContext(context.Background(), method, "/sdk/v1/runs/"+runID+"/steps", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	f.router.ServeHTTP(rec, req)
	return rec
}

func TestWorkflowStepRoutesRateLimit(t *testing.T) {
	t.Parallel()
	const runA, runB, runC = "0190a000-0000-7000-8000-00000000000a", "0190a000-0000-7000-8000-00000000000b", "0190a000-0000-7000-8000-00000000000c"

	t.Run("SEC-081 the step routes count in the limit of the run's project", func(t *testing.T) {
		t.Parallel()
		f := newStepLimitFixture(t, `{"projects":{"p1":{"rest_requests_per_minute":2}}}`, &config.Config{})
		tokenA, tokenB := callTokenOf(t, runA, "p1"), callTokenOf(t, runB, "p1")

		// Two runs of one project share its bucket, saves and reads alike.
		assert.Equal(t, http.StatusOK, f.send(t, http.MethodPost, runA, tokenA).Code)
		assert.Equal(t, http.StatusOK, f.send(t, http.MethodGet, runB, tokenB).Code)
		refused := f.send(t, http.MethodPost, runB, tokenB)

		require.Equal(t, http.StatusTooManyRequests, refused.Code, refused.Body.String())
		var body workflows.ErrorBody
		require.NoError(t, json.Unmarshal(refused.Body.Bytes(), &body))
		assert.Equal(t, workflows.CodeRateLimited, body.Error.Code)
		assert.Equal(t, int64(60_000), body.Error.RetryAfterMs)
		assert.Equal(t, "60", refused.Header().Get(headerRetryAfter))
		assert.Equal(t, int64(2), f.store.reached.Load(), "a refused request never reaches the store")
	})

	t.Run("SEC-081 another project keeps its own bucket", func(t *testing.T) {
		t.Parallel()
		f := newStepLimitFixture(t, `{"projects":{"p1":{"rest_requests_per_minute":1},"p2":{"rest_requests_per_minute":1}}}`, &config.Config{})
		tokenA, tokenC := callTokenOf(t, runA, "p1"), callTokenOf(t, runC, "p2")

		assert.Equal(t, http.StatusOK, f.send(t, http.MethodPost, runA, tokenA).Code)
		assert.Equal(t, http.StatusTooManyRequests, f.send(t, http.MethodPost, runA, tokenA).Code)
		assert.Equal(t, http.StatusOK, f.send(t, http.MethodPost, runC, tokenC).Code)
	})

	t.Run("SEC-081 the per-IP fallback never limits a workflow endpoint", func(t *testing.T) {
		t.Parallel()
		// No project limit and no default: a caller without a project would be counted by its address.
		f := newStepLimitFixture(t, `{}`, &config.Config{RateLimitRequests: 1})
		token := callTokenOf(t, runA, "p1")

		for range 3 {
			assert.Equal(t, http.StatusOK, f.send(t, http.MethodPost, runA, token).Code)
		}
	})

	t.Run("SEC-081 the default project limit counts step requests", func(t *testing.T) {
		t.Parallel()
		f := newStepLimitFixture(t, `{}`, &config.Config{DefaultAPIKeyRateLimit: 1, DefaultAPIKeyRateWindowSecs: 30})
		token := callTokenOf(t, runA, "p1")

		assert.Equal(t, http.StatusOK, f.send(t, http.MethodPost, runA, token).Code)
		refused := f.send(t, http.MethodPost, runA, token)
		assert.Equal(t, http.StatusTooManyRequests, refused.Code)
		assert.Equal(t, "30", refused.Header().Get(headerRetryAfter))
	})

	t.Run("SEC-081 a request without a valid token is refused before it is counted", func(t *testing.T) {
		t.Parallel()
		f := newStepLimitFixture(t, `{"projects":{"p1":{"rest_requests_per_minute":1}}}`, &config.Config{})

		for range 3 {
			assert.Equal(t, http.StatusUnauthorized, f.send(t, http.MethodPost, runA, "not-a-token").Code)
		}
		assert.Equal(t, http.StatusOK, f.send(t, http.MethodPost, runA, callTokenOf(t, runA, "p1")).Code)
	})
}
