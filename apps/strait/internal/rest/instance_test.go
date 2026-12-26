package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// Nothing about an instance route shows to a caller without the internal secret, whatever else it may do: the answer
// is that of a path that does not exist.
func TestREST573_TheInstancePrefixOpensOnlyToTheInternalSecret(t *testing.T) {
	t.Parallel()
	srv, adminToken := newOIDCUsageTestServer(t, usageTestServerOpts{store: &APIStoreMock{
		GetAPIKeyByHashFunc: func(context.Context, string) (*domain.APIKey, error) {
			return &domain.APIKey{ID: "key-1", ProjectID: walkedID, OrgID: walkedID, Scopes: []string{domain.PermissionAll}}, nil
		},
		TouchAPIKeyLastUsedFunc: func(context.Context, string) error { return nil },
		GetOrgRoleFunc: func(context.Context, store.OrgScope, string) (domain.OrgRole, error) {
			return domain.OrgRoleOwner, nil
		},
	}}, func(context.Context, string, string) ([]string, error) { return []string{domain.PermissionAll}, nil })
	runToken, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"run_id": walkedID, "attempt": 1, "exp": time.Now().Add(time.Hour).Unix(), "iss": "strait", "aud": "strait-sdk",
	}).SignedString([]byte(testJWTSigningKey))
	require.NoError(t, err)

	callers := map[string]http.Header{
		"no credentials":  {},
		"an API key":      {"Authorization": {"Bearer strait_" + strings.Repeat("a", 40)}},
		"an admin":        {"Authorization": {"Bearer " + adminToken}, "X-Project-Id": {walkedID}},
		"a run token":     {"Authorization": {"Bearer " + runToken}},
		"a wrong secret":  {"X-Internal-Secret": {"test-secret-valuE"}},
		"an empty secret": {"X-Internal-Secret": {""}},
	}
	// The right secret has a server of its own, because the wrong ones lock their address out.
	secretSrv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	call := func(srv *Server, method, path string, header http.Header) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader("{}"))
		r.Header = lo.Ternary(header == nil, http.Header{}, header.Clone())
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		return w
	}
	ops := lo.Filter(mountedTable(t).ops, func(op *operation, _ int) bool { return op.plane == PlaneInstance })
	require.NotEmpty(t, ops)
	for _, op := range ops {
		method, path, _ := walkRequest(op)
		for name, header := range callers {
			for _, tried := range []string{method, http.MethodTrace, http.MethodOptions, http.MethodGet, http.MethodDelete} {
				w := call(srv, tried, path, header)
				assert.Equal(t, http.StatusNotFound, w.Code, "%s %s by %s: %s", tried, path, name, w.Body)
				assert.Contains(t, w.Body.String(), `"code":"not_found"`, "%s by %s", op.name(), name)
				assert.Empty(t, w.Header().Get("Allow"), "%s by %s", op.name(), name)
			}
		}
		w := call(secretSrv, method, path, http.Header{"X-Internal-Secret": {"test-secret-value"}})
		assert.NotContains(t, []int{http.StatusUnauthorized, http.StatusForbidden}, w.Code, "%s: %s", op.name(), w.Body)
		if w.Code == http.StatusNotFound {
			assert.NotEqual(t, call(srv, method, path, nil).Body.String(), w.Body.String(), "%s: the secret gets in", op.name())
		}
	}
}
