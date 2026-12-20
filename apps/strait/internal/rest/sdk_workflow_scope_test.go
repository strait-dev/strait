package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// workflowCallRoutes are the routes under /v2/sdk/runs/{run_id} that the workflow protocol uses
// (protocol.md section 1, internal/workflowclient HTTPTransport).
var workflowCallRoutes = map[secSweepRoute]bool{
	{Method: http.MethodPost, Route: "/v2/sdk/runs/{run_id}/values"}:           true,
	{Method: http.MethodGet, Route: "/v2/sdk/runs/{run_id}/values/{value_id}"}: true,
}

func workflowScopeCall(t *testing.T, srv *Server, rt secSweepRoute, token string) *httptest.ResponseRecorder {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	r := httptest.NewRequestWithContext(ctx, rt.Method, secRunTokenPath(rt.Route), strings.NewReader(`{}`))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)
	return w
}

func workflowScopeRefused(w *httptest.ResponseRecorder) bool {
	if w.Code != http.StatusForbidden {
		return false
	}
	var body struct {
		Error APIError `json:"error"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		return false
	}
	return body.Error.Code == ErrorCodeForbidden && body.Error.Message == workflowRunTokenScopeMessage
}

func workflowScopeToken(t *testing.T, srv *Server, workflow bool) string {
	t.Helper()
	claims := secRunTokenClaims(1)
	claims.Workflow = workflow
	return secRunTokenMint(t, srv.config.JWTSigningKey, claims)
}

func newWorkflowScopeServer(t *testing.T, kind domain.RunKind) (*Server, *secSweepStore) {
	t.Helper()
	srv, st := newSecSweepServer(t)
	st.SetRunTokenStateFunc(func(context.Context, string) (domain.RunStateName, int, string, error) {
		return domain.RunStateRunning, 1, secSweepOwner, nil
	})
	st.SetRunTokenKind(kind)
	return srv, st
}

func TestSDKWorkflowRunTokenScope_SEC104(t *testing.T) {
	t.Parallel()

	t.Run("SEC-104 the value routes a workflow call needs are on the SDK plane", func(t *testing.T) {
		t.Parallel()
		srv, _ := newWorkflowScopeServer(t, domain.RunKindWorkflow)
		routes := secRunTokenRoutes(t, srv)
		for rt := range workflowCallRoutes {
			assert.Contains(t, routes, rt, "the allowed route must exist")
		}
	})

	for name, workflowToken := range map[string]bool{"the token of a workflow call": true, "the token of a job": false} {
		t.Run("SEC-104 "+name+" on a workflow run is refused on every route the protocol does not use", func(t *testing.T) {
			t.Parallel()
			srv, st := newWorkflowScopeServer(t, domain.RunKindWorkflow)
			token := workflowScopeToken(t, srv, workflowToken)
			routes := secRunTokenRoutes(t, srv)
			require.Greater(t, len(routes), 15, "the sweep must reach the SDK routes")
			for _, rt := range routes {
				if workflowToken && workflowCallRoutes[rt] {
					continue
				}
				start := st.callCount()
				w := workflowScopeCall(t, srv, rt, token)
				assert.True(t, workflowScopeRefused(w), "%s %s: want 403 %q, got %d: %s",
					rt.Method, rt.Route, workflowRunTokenScopeMessage, w.Code, w.Body.String())
				for _, c := range st.mutationsSince(start) {
					assert.Equal(t, "AppendAuditEvents", c.Method, "%s %s: a refused request wrote %s", rt.Method, rt.Route, c.Method)
				}
			}
		})
	}

	t.Run("SEC-104 the token of a workflow call reaches the value routes of its workflow run", func(t *testing.T) {
		t.Parallel()
		srv, _ := newWorkflowScopeServer(t, domain.RunKindWorkflow)
		token := workflowScopeToken(t, srv, true)
		for rt := range workflowCallRoutes {
			w := workflowScopeCall(t, srv, rt, token)
			assert.False(t, workflowScopeRefused(w), "%s %s: %d %s", rt.Method, rt.Route, w.Code, w.Body.String())
			assert.NotEqual(t, http.StatusUnauthorized, w.Code, "%s %s: %s", rt.Method, rt.Route, w.Body.String())
		}
	})

	t.Run("SEC-104 the token of a workflow call is refused on a job run, on every route", func(t *testing.T) {
		t.Parallel()
		srv, _ := newWorkflowScopeServer(t, domain.RunKindJob)
		token := workflowScopeToken(t, srv, true)
		for _, rt := range secRunTokenRoutes(t, srv) {
			w := workflowScopeCall(t, srv, rt, token)
			assert.True(t, workflowScopeRefused(w), "%s %s: %d %s", rt.Method, rt.Route, w.Code, w.Body.String())
		}
	})

	t.Run("SEC-104 the token of a job on a job run is not held to the workflow routes", func(t *testing.T) {
		t.Parallel()
		for _, kind := range []domain.RunKind{domain.RunKindJob, ""} {
			srv, _ := newWorkflowScopeServer(t, kind)
			token := workflowScopeToken(t, srv, false)
			reached := 0
			for _, rt := range secRunTokenRoutes(t, srv) {
				w := workflowScopeCall(t, srv, rt, token)
				assert.False(t, workflowScopeRefused(w), "%s %s: %s", rt.Method, rt.Route, w.Body.String())
				if w.Code != http.StatusUnauthorized && w.Code != http.StatusGone && w.Code != http.StatusForbidden {
					reached++
				}
			}
			assert.Greater(t, reached, 10, "a job run's token must reach the handlers")
		}
	})
}

func TestWorkflowCallRoute_SEC104(t *testing.T) {
	t.Parallel()

	request := func(method, rest string) *http.Request {
		r := httptest.NewRequestWithContext(t.Context(), method, "/", nil)
		rctx := chi.NewRouteContext()
		rctx.RoutePath = rest
		return r.WithContext(context.WithValue(r.Context(), chi.RouteCtxKey, rctx))
	}
	for name, tc := range map[string]struct {
		method, rest string
		want         bool
	}{
		"upload a value":          {http.MethodPost, "/values", true},
		"read a value":            {http.MethodGet, "/values/abc", true},
		"list values":             {http.MethodGet, "/values", false},
		"read with an empty id":   {http.MethodGet, "/values/", false},
		"read a nested path":      {http.MethodGet, "/values/abc/def", false},
		"delete a value":          {http.MethodDelete, "/values/abc", false},
		"complete the run":        {http.MethodPost, "/complete", false},
		"heartbeat":               {http.MethodPost, "/heartbeat", false},
		"payload":                 {http.MethodGet, "/payload", false},
		"no path left":            {http.MethodPost, "", false},
		"a values lookalike path": {http.MethodPost, "/values-x", false},
	} {
		t.Run("SEC-104 "+name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, workflowCallRoute(request(tc.method, tc.rest)))
		})
	}
	t.Run("SEC-104 a request with no route context", func(t *testing.T) {
		t.Parallel()
		assert.False(t, workflowCallRoute(httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/values", nil)))
	})
}
