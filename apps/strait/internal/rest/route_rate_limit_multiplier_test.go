package rest

import (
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
}
