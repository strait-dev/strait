package rest

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// Nothing writes the enqueue outbox, so no route, scope or document may offer
// to look after it.
func TestEnqueueOutboxIsNotServed(t *testing.T) {
	t.Parallel()

	t.Run("REST-460 no route of the enqueue outbox answers", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		const row = "/v2/admin/outbox/0198f1a2-0000-7000-8000-000000000001"
		for _, route := range []struct{ method, path string }{
			{http.MethodGet, "/v2/admin/outbox"},
			{http.MethodGet, row},
			{http.MethodPost, row + "/retry"},
			{http.MethodPost, row + "/purge"},
		} {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(route.method, route.path, `{}`))
			assert.Equal(t, http.StatusNotFound, w.Code, "%s %s", route.method, route.path)
		}
	})

	t.Run("REST-460 the OpenAPI document names no enqueue outbox route", func(t *testing.T) {
		t.Parallel()
		paths, ok := fetchOpenAPISpec(t)["paths"].(map[string]any)
		require.True(t, ok)
		require.NotEmpty(t, paths)
		for path := range paths {
			assert.NotContains(t, path, "outbox")
		}
	})

	t.Run("REST-460 its scopes are refused and no system role holds them", func(t *testing.T) {
		t.Parallel()
		for _, scope := range []string{"outbox:read", "outbox:retry", "outbox:purge"} {
			require.Error(t, domain.ValidatePermissions([]string{scope}))
			for role, permissions := range domain.BuiltInRolePermissions {
				assert.NotContains(t, permissions, scope, role)
			}
		}
	})
}
