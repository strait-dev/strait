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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
)

func TestRunTokenBoundaryP2(t *testing.T) {
	t.Parallel()

	t.Run("ACC-086 a run token is rejected at the instant of exp and accepted one second before", func(t *testing.T) {
		t.Parallel()
		exp := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
		ms := &workerTaskAPIStoreMock{
			APIStoreMock: &APIStoreMock{},
			status:       domain.RunStateRunning,
			attempt:      1,
			projectID:    "proj-1",
		}
		srv := NewServer(ServerDeps{
			Config: &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testSigningKey},
			Store:  ms,
			Queue:  &mockQueue{},
		})
		closeOnCleanup(t, srv)
		tok := signToken(t, testSigningKey, "run-1", exp)

		for _, tc := range []struct {
			name   string
			at     time.Time
			wantOK bool
		}{
			{"one second before", exp.Add(-time.Second), true},
			{"the instant", exp, false},
			{"one second after", exp.Add(time.Second), false},
		} {
			srv.authClock = func() time.Time { return tc.at }
			var called atomic.Bool
			handler := srv.runTokenAuth(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				called.Store(true)
				w.WriteHeader(http.StatusOK)
			}))
			r := authRequest(t, "run-1")
			r.Header.Set("Authorization", "Bearer "+tok)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if tc.wantOK {
				assert.Equal(t, http.StatusOK, w.Code, tc.name)
				assert.True(t, called.Load(), tc.name)
			} else {
				assert.Equal(t, http.StatusUnauthorized, w.Code, tc.name)
				assert.False(t, called.Load(), tc.name)
			}
		}
	})
}

// TestRunTokenManagementRoutesP2 proves a run token never reaches a
// management route: the store sees no read or write, so the token carries run
// scopes only.
func TestRunTokenManagementRoutesP2(t *testing.T) {
	t.Parallel()

	t.Run("ACC-091 a run token is refused on routes that create keys, change roles and read secrets", func(t *testing.T) {
		t.Parallel()
		// An APIStoreMock with no funcs panics on any store call, so a route that
		// let the token through to a handler would fail the test loudly.
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		tok := signToken(t, testSigningKey, "run-1", time.Now().Add(time.Hour))

		routes := []struct {
			method, path, body string
		}{
			{http.MethodPost, "/v1/api-keys", `{"name":"x","scopes":["*"]}`},
			{http.MethodPost, "/v1/api-keys/key-1/rotate", `{}`},
			{http.MethodDelete, "/v1/api-keys/key-1", ``},
			{http.MethodGet, "/v1/api-keys", ``},
			{http.MethodPost, "/v1/roles", `{"name":"r","permissions":["*"]}`},
			{http.MethodPost, "/v1/members", `{"user_id":"u","role_id":"r"}`},
			{http.MethodGet, "/v1/secrets?environment=production", ``},
			{http.MethodPost, "/v1/secrets", `{"job_id":"j","name":"S","value":"v","environment":"production"}`},
			{http.MethodGet, "/v1/secrets/sec-1", ``},
		}
		for _, rt := range routes {
			t.Run(rt.method+" "+rt.path, func(t *testing.T) {
				t.Parallel()

				r := httptest.NewRequestWithContext(t.Context(), rt.method, rt.path, nil)
				if rt.body != "" {
					r = httptest.NewRequestWithContext(t.Context(), rt.method, rt.path, strings.NewReader(rt.body))
				}
				r.Header.Set("Authorization", "Bearer "+tok)
				r.Header.Set("Content-Type", "application/json")
				r.Header.Set("X-Project-Id", "proj-1")
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, r)
				require.Equal(t, http.StatusUnauthorized, w.Code, w.Body.String())
			})
		}
	})
}

// TestRunTokenParsedOnceP2 pins what the one verified parse hands on: the audit
// entry of a refused token still says the token named its issuer.
func TestRunTokenParsedOnceP2(t *testing.T) {
	t.Parallel()

	t.Run("ACC-180 a token refused for its run is audited as naming its issuer", func(t *testing.T) {
		t.Parallel()
		events := make(chan *domain.AuditEvent, 1)
		ms := &workerTaskAPIStoreMock{
			APIStoreMock: &APIStoreMock{
				AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, ev *domain.AuditEvent) error {
					events <- ev
					return nil
				}),
			},
			status:    domain.RunStateCompleted,
			attempt:   1,
			projectID: "proj-1",
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		handler := srv.runTokenAuth(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		r := authRequest(t, "run-1")
		r.Header.Set("Authorization", "Bearer "+signToken(t, testSigningKey, "run-1", time.Now().Add(time.Hour)))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		require.Equal(t, http.StatusGone, w.Code, w.Body.String())

		ev := waitForAuditEvent(t, events)
		require.Equal(t, domain.AuditActionAuthRunTokenRejected, ev.Action)
		var details map[string]any
		require.NoError(t, json.Unmarshal(ev.Details, &details))
		assert.Equal(t, true, details["issuer_present"])
		assert.Equal(t, "terminal_run", details["reason"])
	})
}
