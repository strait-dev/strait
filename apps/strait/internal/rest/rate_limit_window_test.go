package rest

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/config"
)

// RATE_LIMIT_REQUESTS is a number of requests in one RATE_LIMIT_WINDOW. The limit
// by address that answers for a request with no project or key limit counts over
// the same window, not over a minute of its own.
func TestResolveRateLimit_AddressLimitUsesTheConfiguredWindow_REST528(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		window time.Duration
		want   int
	}{
		{window: time.Second, want: 1},
		{window: 10 * time.Minute, want: 600},
		{window: 500 * time.Millisecond, want: 1},
		{window: 0, want: 60},
	} {
		s := &Server{config: &config.Config{RateLimitRequests: 10, RateLimitWindow: tc.window}}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil)

		got := s.resolveRateLimit(req.Context(), req, "proj-1", "key-1")

		assert.Equal(t, 10, got.limit)
		assert.Equal(t, tc.want, got.windowSecs, "window %s", tc.window)
	}
}
