package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

const secRunTokenRun = "run-token-1"

// secRunTokenMint signs a run token with the given claims.
func secRunTokenMint(t *testing.T, key string, claims runTokenClaims) string {
	t.Helper()
	signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(key))
	require.NoError(t, err)
	return signed
}

func secRunTokenClaims(attempt int) runTokenClaims {
	return runTokenClaims{
		Attempt:   attempt,
		Claim:     testTokenClaim,
		Issuer:    domain.RunTokenIssuer,
		Subject:   secRunTokenRun,
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		IssuedAt:  jwt.NewNumericDate(time.Now()),
	}
}

// secRunTokenRoutes lists every route of the run token plane.
func secRunTokenRoutes(t *testing.T, srv *Server) []secSweepRoute {
	t.Helper()
	var routes []secSweepRoute
	require.NoError(t, chi.Walk(srv.router, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		route = strings.ReplaceAll(route, "/*/", "/")
		// The step routes of workflow runs take the token of a call, not a run token: the workflows module checks
		// it, and TestStepRoutes_TokenOfAnotherRun_WFL027 refuses the token of another run there.
		if route == "/v2/sdk/runs/{run_id}/steps" {
			return nil
		}
		if strings.HasPrefix(route, "/v2/sdk/runs/{run_id}") && method != http.MethodOptions && method != http.MethodHead {
			routes = append(routes, secSweepRoute{Method: method, Route: route})
		}
		return nil
	}))
	return routes
}

func secRunTokenPath(route string) string {
	path := strings.ReplaceAll(route, "{run_id}", secRunTokenRun)
	for {
		start := strings.Index(path, "{")
		if start < 0 {
			return path
		}
		end := strings.Index(path[start:], "}")
		path = path[:start] + "res-param" + path[start+end+1:]
	}
}

func TestSecurityRunToken(t *testing.T) {
	t.Parallel()

	newServer := func(t *testing.T, status domain.RunStateName, attempt int) (*Server, *secSweepStore) {
		t.Helper()
		srv, st := newSecSweepServer(t)
		st.SetRunTokenStateFunc(func(context.Context, string) (domain.RunStateName, int, string, error) {
			return status, attempt, secSweepOwner, nil
		})
		return srv, st
	}
	call := func(srv *Server, rt secSweepRoute, token string) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(t.Context(), rt.Method, secRunTokenPath(rt.Route), strings.NewReader(`{}`))
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		srv.ServeHTTP(w, r.WithContext(ctx))
		return w
	}

	t.Run("SEC-064 a run token is refused on every route once the run is terminal", func(t *testing.T) {
		t.Parallel()

		statuses := []domain.RunStateName{
			domain.RunStateCompleted, domain.RunStateFailed, domain.RunStateTimedOut, domain.RunStateDeadLetter,
			domain.RunStateDeadLetter, domain.RunStateCanceled, domain.RunStateExpired, domain.RunStateDeadLetter,
		}
		for _, status := range statuses {
			require.True(t, status.IsTerminal(), status)
		}
		srv, st := newServer(t, domain.RunStateRunning, 1)
		routes := secRunTokenRoutes(t, srv)
		require.Greater(t, len(routes), 15, "the sweep must reach the SDK routes")
		token := secRunTokenMint(t, srv.config.JWTSigningKey, secRunTokenClaims(1))

		for _, status := range statuses {
			st.SetRunTokenStateFunc(func(context.Context, string) (domain.RunStateName, int, string, error) {
				return status, 1, secSweepOwner, nil
			})
			for _, rt := range routes {
				start := st.callCount()
				w := call(srv, rt, token)
				assert.Equal(t, http.StatusGone, w.Code, "%s %s after %s: %s", rt.Method, rt.Route, status, w.Body.String())
				for _, c := range st.mutationsSince(start) {
					assert.Equal(t, "AppendAuditEvents", c.Method, "%s %s wrote %s after the run ended", rt.Method, rt.Route, c.Method)
				}
			}
		}
	})

	t.Run("SEC-064 the same token is accepted while the run is live", func(t *testing.T) {
		t.Parallel()

		srv, _ := newServer(t, domain.RunStateRunning, 1)
		token := secRunTokenMint(t, srv.config.JWTSigningKey, secRunTokenClaims(1))
		reached := 0
		for _, rt := range secRunTokenRoutes(t, srv) {
			w := call(srv, rt, token)
			if w.Code != http.StatusUnauthorized && w.Code != http.StatusGone && w.Code != http.StatusForbidden {
				reached++
			}
		}
		assert.Greater(t, reached, 10, "a live run's token must reach the handlers")
	})

	t.Run("SEC-064 a token from an earlier attempt is refused after a retry", func(t *testing.T) {
		t.Parallel()

		srv, _ := newServer(t, domain.RunStateRunning, 2)
		token := secRunTokenMint(t, srv.config.JWTSigningKey, secRunTokenClaims(1))
		for _, rt := range secRunTokenRoutes(t, srv) {
			w := call(srv, rt, token)
			assert.Equal(t, http.StatusConflict, w.Code, "%s %s: %s", rt.Method, rt.Route, w.Body.String())
		}
	})

	t.Run("SEC-064 a token is refused for another run, past its expiry, or from another issuer or key", func(t *testing.T) {
		t.Parallel()

		srv, _ := newServer(t, domain.RunStateRunning, 1)
		key := srv.config.JWTSigningKey
		expired := secRunTokenClaims(1)
		expired.ExpiresAt = jwt.NewNumericDate(time.Now().Add(-time.Minute))
		noExp := secRunTokenClaims(1)
		noExp.ExpiresAt = nil
		otherIssuer := secRunTokenClaims(1)
		otherIssuer.Issuer = "strait:sse-token"
		noIssuer := secRunTokenClaims(1)
		noIssuer.Issuer = ""
		otherRun := secRunTokenClaims(1)
		otherRun.Subject = "run-other"
		noAttempt := secRunTokenClaims(0)

		cases := map[string]struct {
			token string
			want  int
		}{
			"expired":        {secRunTokenMint(t, key, expired), http.StatusUnauthorized},
			"no expiry":      {secRunTokenMint(t, key, noExp), http.StatusUnauthorized},
			"other issuer":   {secRunTokenMint(t, key, otherIssuer), http.StatusUnauthorized},
			"no issuer":      {secRunTokenMint(t, key, noIssuer), http.StatusUnauthorized},
			"wrong key":      {secRunTokenMint(t, "another-signing-key-of-sufficient-length", secRunTokenClaims(1)), http.StatusUnauthorized},
			"no attempt":     {secRunTokenMint(t, key, noAttempt), http.StatusUnauthorized},
			"another run":    {secRunTokenMint(t, key, otherRun), http.StatusForbidden},
			"not a token":    {"garbage", http.StatusUnauthorized},
			"none algorithm": {"eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0.eyJzdWIiOiJydW4tdG9rZW4tMSJ9.", http.StatusUnauthorized},
		}
		routes := secRunTokenRoutes(t, srv)
		for name, tc := range cases {
			for _, rt := range routes {
				w := call(srv, rt, tc.token)
				if !assert.Equal(t, tc.want, w.Code, "%s: %s %s: %s", name, rt.Method, rt.Route, w.Body.String()) {
					return
				}
			}
		}
		assert.True(t, slices.ContainsFunc(routes, func(r secSweepRoute) bool { return r.Method == http.MethodPost }))
	})
}
