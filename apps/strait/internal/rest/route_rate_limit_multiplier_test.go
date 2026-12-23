package rest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
)

// The route limits are fixed numbers in the route table, for example 10 API key changes a minute
// per address. A test backend that serves a whole suite from one address scales them with
// RouteRateLimitMultiplier; the unset value keeps them as they are.
func TestRouteRateLimitMultiplier(t *testing.T) {
	t.Parallel()

	const path = "/v2/api-keys/0198f1a2-0000-7000-8000-000000000001/rotate" // 10 requests a minute
	requestsUntilLimited := func(t *testing.T, multiplier, attempts int) int {
		t.Helper()
		srv := NewServer(ServerDeps{
			Config: &config.Config{
				InternalSecret:           "test-secret-value",
				MaxBulkTriggerItems:      500,
				JWTSigningKey:            testJWTSigningKey,
				RateLimitRequests:        100000,
				RateLimitWindow:          time.Minute,
				RouteRateLimitMultiplier: multiplier,
			},
			Store: &APIStoreMock{},
			Queue: &mockQueue{},
		})
		closeOnCleanup(t, srv)
		for i := 1; i <= attempts; i++ {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodPost, path, `{}`))
			if w.Code == http.StatusTooManyRequests {
				return i
			}
		}
		return 0
	}

	t.Run("REST-211 the unset multiplier keeps the route limit", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, 11, requestsUntilLimited(t, 0, 30))
		assert.Equal(t, 11, requestsUntilLimited(t, 1, 30))
	})

	t.Run("REST-211 a multiplier scales the route limit", func(t *testing.T) {
		t.Parallel()
		limited := requestsUntilLimited(t, 5, 80)
		require.NotZero(t, limited, "the scaled limit is still a limit")
		assert.Equal(t, 51, limited)
	})

	t.Run("REST-592 a refusal of each limit has the error body and Retry-After", func(t *testing.T) {
		t.Parallel()
		for name, change := range map[string]func(*config.Config){
			"the limit of a route":       func(c *config.Config) { c.RateLimitRequests = 100000 },
			"the limit of every request": func(c *config.Config) { c.RateLimitRequests = 1 },
		} {
			cfg := &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey, RateLimitWindow: time.Minute}
			change(cfg)
			srv := NewServer(ServerDeps{Config: cfg, Store: &APIStoreMock{}, Queue: &mockQueue{}})
			closeOnCleanup(t, srv)
			w := httptest.NewRecorder()
			for range 30 {
				w = httptest.NewRecorder()
				srv.ServeHTTP(w, authedRequest(http.MethodPost, path, `{}`))
				if w.Code == http.StatusTooManyRequests {
					break
				}
			}
			require.Equal(t, http.StatusTooManyRequests, w.Code, name)
			assert.Equal(t, "60", w.Header().Get("Retry-After"), name)
			assert.Equal(t, "application/json", w.Header().Get("Content-Type"), name)
			var body ErrorResponse
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body), "%s: %s", name, w.Body)
			require.NotNil(t, body.Error, name)
			assert.Equal(t, ErrorCodeRateLimited, body.Error.Code, name)
		}
	})
}
