package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/config"
)

// A fetch of the signing keys outlives the request that started it, so the
// server has to wait for it.
func TestServerCloseWaitsForKeyFetches(t *testing.T) {
	t.Parallel()
	for name, get := range map[string]func(*Server) access.SigningKeys{
		"ACC-204 the session key set": func(s *Server) access.SigningKeys { return s.sessions.Keys },
		"ACC-204 the OIDC key set":    func(s *Server) access.SigningKeys { return s.oidcVerifier.keys },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			started, release := make(chan struct{}), make(chan struct{})
			var answered atomic.Bool
			issuer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				close(started)
				<-release
				answered.Store(true)
				_, _ = w.Write([]byte(`{"keys":[]}`))
			}))
			t.Cleanup(issuer.Close)
			srv := NewServer(ServerDeps{
				Config: &config.Config{
					InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey,
					SessionJWKSURL: issuer.URL, SessionIssuer: "https://dashboard.test", SessionAudience: "strait-session",
					OIDCEnabled: true, OIDCIssuer: "https://idp.test", OIDCAudience: "strait-api", OIDCJWKSURL: issuer.URL,
				},
				Store: &APIStoreMock{},
				Queue: &mockQueue{},
			})
			ctx, cancel := context.WithCancel(t.Context())
			gone := make(chan error, 1)
			go func() {
				_, err := get(srv).Key(ctx, "key-1")
				gone <- err
			}()
			<-started
			cancel()
			require.ErrorIs(t, <-gone, access.ErrUnavailable)

			closed := make(chan struct{})
			go func() {
				srv.Close()
				close(closed)
			}()
			select {
			case <-closed:
				t.Error("the server closed while a key fetch was running")
			case <-time.After(200 * time.Millisecond):
			}
			close(release)
			<-closed

			assert.True(t, answered.Load(), "the server closed before the key fetch ended")
		})
	}
}
