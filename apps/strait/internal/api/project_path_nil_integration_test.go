//go:build integration

package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"strait/internal/domain"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The nil UUID marks rows that have no project, so no project has it. A path that
// names it is refused as the client's error, whoever asks, and is never answered
// as a failure of the server.
func TestNilProjectIDInThePathIsNeverAServerError(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "nil-path")

	key := func(raw, orgID string) string {
		require.NoError(t, api.admin.CreateAPIKey(ctx, &domain.APIKey{
			ID: uuid.Must(uuid.NewV7()).String(), ProjectID: projectID, OrgID: orgID, Name: raw,
			KeyHash: hashAPIKey(raw), KeyPrefix: raw[:domain.APIKeyPrefixLen],
			Scopes: []string{
				domain.ScopeProjectsRead, domain.ScopeProjectsManage, domain.ScopeJobsRead,
				domain.ScopeJobsWrite, domain.ScopeWorkflowsRead, domain.ScopeRBACManage,
			},
		}))
		return raw
	}
	orgKey := key("strait_nilpath_organization_key", "org-nil-path")
	projectKey := key("strait_nilpath_one_project_key", "")

	send := func(bearer, method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+bearer)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		api.srv.ServeHTTP(rec, req)
		return rec
	}

	// A caller the access rule admits is stopped by the store, which takes the nil
	// UUID as no id (400). Anyone else is refused by the rule first (403).
	const bad, forbidden, notFound = http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound
	routes := []struct {
		method, path, body       string
		orgKey, ownKey, internal int
	}{
		{method: http.MethodGet, path: "/v1/projects/%s", orgKey: bad, ownKey: forbidden, internal: bad},
		{method: http.MethodDelete, path: "/v1/projects/%s", orgKey: forbidden, ownKey: forbidden, internal: bad},
		{method: http.MethodPut, path: "/v1/projects/%s/suspension", orgKey: forbidden, ownKey: forbidden, internal: bad},
		{method: http.MethodDelete, path: "/v1/projects/%s/suspension", orgKey: forbidden, ownKey: forbidden, internal: bad},
		{method: http.MethodGet, path: "/v1/projects/%s/settings", orgKey: bad, ownKey: forbidden, internal: bad},
		{method: http.MethodPut, path: "/v1/projects/%s/settings", body: `{}`, orgKey: bad, ownKey: forbidden, internal: bad},
		{method: http.MethodGet, path: "/v1/workflow-policies/%s", orgKey: notFound, ownKey: notFound, internal: notFound},
	}
	for _, route := range routes {
		for _, spelled := range []string{uuid.Nil.String(), strings.ReplaceAll(uuid.Nil.String(), "-", "")} {
			path := strings.Replace(route.path, "%s", spelled, 1)
			name := "ACC-162 " + route.method + " " + path
			t.Run(name+" with an organization key", func(t *testing.T) {
				rec := send(orgKey, route.method, path, route.body)
				assert.Equal(t, route.orgKey, rec.Code, rec.Body.String())
			})
			t.Run(name+" with a project key", func(t *testing.T) {
				rec := send(projectKey, route.method, path, route.body)
				assert.Equal(t, route.ownKey, rec.Code, rec.Body.String())
			})
			t.Run(name+" with the internal secret", func(t *testing.T) {
				rec := api.internal(route.method, path, projectID, route.body)
				assert.Equal(t, route.internal, rec.Code, rec.Body.String())
			})
		}
	}
}
