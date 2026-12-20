//go:build integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/publicid/publicidtest"
)

var routeParam = regexp.MustCompile(`\{[^}]+\}`)

// TestRoutesNeverFailWithoutAProject calls every route the way an internal
// caller that named no project does. A route may refuse or find nothing, but
// none may answer a server error: a tenant row is never read without its
// project, and the refusal is a typed 400.
func TestRoutesNeverFailWithoutAProject(t *testing.T) {
	api := newAppRoleAPI(t)
	const anID = "00000000-0000-4000-8000-000000000001"

	type route struct{ method, path string }
	var routes []route
	require.NoError(t, chi.Walk(api.srv.router, func(method, path string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		path = strings.ReplaceAll(path, "/*", "")
		routes = append(routes, route{method, routeParam.ReplaceAllString(path, anID)})
		return nil
	}))
	require.NotEmpty(t, routes)

	t.Run("DB-025 an internal caller with no project gets no server error", func(t *testing.T) {
		for _, r := range routes {
			if strings.Contains(r.path, "/events/stream") || strings.Contains(r.path, "/stream") {
				continue
			}
			body := ""
			if r.method != http.MethodGet && r.method != http.MethodDelete {
				body = `{}`
			}
			req := httptest.NewRequestWithContext(context.Background(), r.method, r.path, strings.NewReader(body))
			req.Header.Set("X-Internal-Secret", "test-secret-value")
			req.Header.Set("Accept", "application/json")
			if body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			rec := httptest.NewRecorder()
			publicidtest.Customer(api.srv).ServeHTTP(rec, req)
			// 501 and 503 name a service this server was built without.
			assert.NotEqual(t, http.StatusInternalServerError, rec.Code, "%s %s: %s", r.method, r.path, rec.Body.String())
		}
	})

	t.Run("DB-025 a project route says which header is missing", func(t *testing.T) {
		rec := api.internal(http.MethodGet, "/v2/log-drains", "", "")
		require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "X-Project-Id")
	})
}
