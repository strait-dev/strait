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

func TestRealIP_JoinsAllForwardedHeaderLines(t *testing.T) {
	t.Parallel()

	trusted := parseTrustedProxies([]string{"10.0.0.0/8"})
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	r.RemoteAddr = "10.0.0.5:443"
	r.Header.Add("X-Forwarded-For", "1.1.1.1")
	r.Header.Add("X-Forwarded-For", "198.51.100.7")
	assert.Equal(t, "198.51.100.7", realIP(r, trusted))

	malformed := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	malformed.RemoteAddr = "10.0.0.5:443"
	malformed.Header.Add("X-Forwarded-For", "1.1.1.1")
	malformed.Header.Add("X-Forwarded-For", "not-an-ip")
	assert.Equal(t, "10.0.0.5", realIP(malformed, trusted), "a malformed rightmost hop falls back to the peer")
}

func TestRESTClientIPComesFromTheTrustedProxyOnly(t *testing.T) {
	t.Parallel()

	newServer := func(t *testing.T, trusted []string) *Server {
		t.Helper()
		srv := NewServer(ServerDeps{
			Config: &config.Config{
				InternalSecret:      "test-secret-value",
				MaxBulkTriggerItems: 500,
				JWTSigningKey:       testJWTSigningKey,
				RateLimitRequests:   2,
				RateLimitWindow:     time.Minute,
				TrustedProxies:      trusted,
			},
			Store: &APIStoreMock{},
			Queue: &mockQueue{},
		})
		closeOnCleanup(t, srv)
		return srv
	}
	hit := func(srv *Server, peer string, xff string) int {
		req := authedRequest(http.MethodGet, "/v2/no-such-route", "")
		req.RemoteAddr = peer
		if xff != "" {
			req.Header.Set("X-Forwarded-For", xff)
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec.Code
	}

	t.Run("REST-105 a spoofed forwarded address does not change the bucket behind a trusted proxy", func(t *testing.T) {
		t.Parallel()
		srv := newServer(t, []string{"10.0.0.0/8"})

		// The load balancer appends the address it saw, so the real client is the last
		// untrusted hop. Every request below is the same client with a different forged prefix.
		got := []int{
			hit(srv, "10.0.0.5:443", "1.1.1.1, 198.51.100.7"),
			hit(srv, "10.0.0.5:443", "2.2.2.2, 198.51.100.7"),
			hit(srv, "10.0.0.5:443", "3.3.3.3, 198.51.100.7"),
		}

		assert.Equal(t, []int{http.StatusNotFound, http.StatusNotFound, http.StatusTooManyRequests}, got)
		assert.Equal(t, http.StatusNotFound, hit(srv, "10.0.0.5:443", "1.1.1.1, 198.51.100.8"), "a different real client has its own bucket")
	})

	t.Run("REST-105 a forwarded header from an untrusted peer is ignored", func(t *testing.T) {
		t.Parallel()
		srv := newServer(t, []string{"10.0.0.0/8"})

		got := []int{
			hit(srv, "203.0.113.9:5000", "1.1.1.1"),
			hit(srv, "203.0.113.9:5000", "2.2.2.2"),
			hit(srv, "203.0.113.9:5000", "3.3.3.3"),
		}

		assert.Equal(t, []int{http.StatusNotFound, http.StatusNotFound, http.StatusTooManyRequests}, got)
	})

	t.Run("REST-105 with no trusted proxy the forwarded header never counts", func(t *testing.T) {
		t.Parallel()
		srv := newServer(t, nil)

		require.Equal(t, http.StatusNotFound, hit(srv, "203.0.113.9:5000", "9.9.9.1"))
		require.Equal(t, http.StatusNotFound, hit(srv, "203.0.113.9:5000", "9.9.9.2"))
		assert.Equal(t, http.StatusTooManyRequests, hit(srv, "203.0.113.9:5000", "9.9.9.3"))
	})
}
