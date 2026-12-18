package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

// boundaryWrites records the store writes a refused request must never reach.
type boundaryWrites struct {
	settings int
	deletes  int
	secrets  int
}

// boundaryServer serves one API key against two projects of the same
// organization, so only the project and environment rules can refuse it.
func boundaryServer(t *testing.T, key domain.APIKey) (*Server, *boundaryWrites) {
	t.Helper()

	writes := &boundaryWrites{}
	ms := &APIStoreMock{
		GetAPIKeyByHashFunc: func(context.Context, string) (*domain.APIKey, error) {
			k := key
			return &k, nil
		},
		TouchAPIKeyLastUsedFunc: func(context.Context, string) error { return nil },
		GetProjectFunc: func(_ context.Context, tenant store.ProjectScope) (*domain.Project, error) {
			return &domain.Project{ID: tenant.ProjectID(), OrgID: "org-1", Name: "p"}, nil
		},
		UpdateProjectSettingsFunc: func(context.Context, store.ProjectScope, domain.ProjectSettingsPatch) error {
			writes.settings++
			return nil
		},
		DeleteProjectFunc: func(context.Context, store.ProjectScope) error {
			writes.deletes++
			return nil
		},
		ListEnvironmentsFunc: func(context.Context, store.TenantScope, int, *domain.PageCursor) ([]domain.Environment, error) {
			return nil, nil
		},
		CreateJobSecretFunc: func(context.Context, store.TenantScope, *domain.JobSecret) error {
			writes.secrets++
			return nil
		},
		GetJobSecretFunc: func(_ context.Context, _ store.TenantScope, id string) (*domain.JobSecret, error) {
			secret := &domain.JobSecret{ID: id, ProjectID: key.ProjectID, Environment: "production", SecretKey: "ENDPOINT_URL"}
			switch id {
			case "sec-variable":
				secret.SecretKey = "API_TOKEN"
			case "sec-job":
				secret.SecretKey, secret.JobID = "API_TOKEN", "job-1"
			}
			return secret, nil
		},
		UpdateJobSecretValueFunc: func(_ context.Context, _ store.TenantScope, id string, _ straitcrypto.Secret) (*domain.JobSecret, error) {
			writes.secrets++
			return &domain.JobSecret{ID: id}, nil
		},
		DeleteJobSecretFunc: func(context.Context, store.TenantScope, string) error {
			writes.secrets++
			return nil
		},
	}
	return newTestServer(t, ms, &mockQueue{}, nil), writes
}

func serveWithAPIKey(srv *Server, method, url, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, url, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer strait_testkey")
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	return w
}

func TestProjectSettings_KeyOfSiblingProjectRefused_PROJ017(t *testing.T) {
	t.Parallel()

	srv, writes := boundaryServer(t, domain.APIKey{
		ID: "key-1", ProjectID: "proj-a",
		Scopes: []string{domain.ScopeJobsRead, domain.ScopeProjectsManage},
	})

	read := serveWithAPIKey(srv, http.MethodGet, "/v1/projects/proj-b/settings", "")
	assert.Equal(t, http.StatusForbidden, read.Code, read.Body.String())

	write := serveWithAPIKey(srv, http.MethodPut, "/v1/projects/proj-b/settings", `{"timezone":"UTC"}`)
	assert.Equal(t, http.StatusForbidden, write.Code, write.Body.String())
	assert.Zero(t, writes.settings)
}

func TestProjectSettings_OrgKeyReachesSiblingProject_PROJ016(t *testing.T) {
	t.Parallel()

	srv, writes := boundaryServer(t, domain.APIKey{
		ID: "key-1", ProjectID: "proj-a", OrgID: "org-1",
		Scopes: []string{domain.ScopeJobsRead, domain.ScopeProjectsManage},
	})

	write := serveWithAPIKey(srv, http.MethodPut, "/v1/projects/proj-b/settings", `{"timezone":"UTC"}`)
	require.Equal(t, http.StatusOK, write.Code, write.Body.String())
	assert.Equal(t, 1, writes.settings)
}

// The settings hold the key lifetime, the retention and the limits of a project, so changing them
// takes the permission that administers it.
func TestProjectSettings_ChangeNeedsProjectsManage_PROJ130(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name   string
		scopes []string
		want   int
	}{
		{name: "jobs:write", scopes: []string{domain.ScopeJobsRead, domain.ScopeJobsWrite}, want: http.StatusForbidden},
		{name: "projects:write", scopes: []string{domain.ScopeProjectsWrite}, want: http.StatusForbidden},
		{name: "the operator role", scopes: domain.SystemRolePermissions["operator"], want: http.StatusForbidden},
		{name: "the CLI default scopes", scopes: domain.CLIDefaultScopes, want: http.StatusForbidden},
		{name: "projects:manage", scopes: []string{domain.ScopeProjectsManage}, want: http.StatusOK},
		{name: "the admin role", scopes: domain.SystemRolePermissions["admin"], want: http.StatusOK},
	} {
		t.Run("PROJ-130 "+tt.name, func(t *testing.T) {
			t.Parallel()
			srv, writes := boundaryServer(t, domain.APIKey{ID: "key-1", ProjectID: "proj-a", Scopes: tt.scopes})

			got := serveWithAPIKey(srv, http.MethodPut, "/v1/projects/proj-a/settings", `{"max_key_lifetime_days":365}`)

			assert.Equal(t, tt.want, got.Code, got.Body.String())
			if tt.want == http.StatusOK {
				assert.Equal(t, 1, writes.settings)
				return
			}
			assert.Contains(t, got.Body.String(), domain.ScopeProjectsManage)
			assert.Zero(t, writes.settings)
		})
	}
}

func TestProjectWideWrites_EnvironmentKeyRefused_ACC137(t *testing.T) {
	t.Parallel()

	srv, writes := boundaryServer(t, domain.APIKey{
		ID: "key-1", ProjectID: "proj-a", EnvironmentID: "env-1",
		Scopes: []string{domain.ScopeJobsWrite, domain.ScopeProjectsManage},
	})

	settings := serveWithAPIKey(srv, http.MethodPut, "/v1/projects/proj-a/settings", `{"timezone":"UTC"}`)
	assert.Equal(t, http.StatusForbidden, settings.Code, settings.Body.String())

	remove := serveWithAPIKey(srv, http.MethodDelete, "/v1/projects/proj-a", "")
	assert.Equal(t, http.StatusForbidden, remove.Code, remove.Body.String())

	assert.Zero(t, writes.settings)
	assert.Zero(t, writes.deletes)
}

// A secret with no job is an environment variable, so writing it through the
// secret routes needs jobs:write as the environment route does.
func TestSecretRoutes_EnvironmentVariableNeedsJobsWrite_ACC108(t *testing.T) {
	t.Parallel()

	writesOf := []struct{ name, method, url, body string }{
		{"create the endpoint override", http.MethodPost, "/v1/secrets", `{"project_id":"proj-a","secret_key":"ENDPOINT_URL","value":"https://example.com/hook"}`},
		{"update the endpoint override", http.MethodPatch, "/v1/secrets/sec-1", `{"value":"https://example.com/other"}`},
		{"delete the endpoint override", http.MethodDelete, "/v1/secrets/sec-1", ""},
		{"create a variable", http.MethodPost, "/v1/secrets", `{"project_id":"proj-a","secret_key":"API_TOKEN","value":"one"}`},
		{"update a variable", http.MethodPatch, "/v1/secrets/sec-variable", `{"value":"two"}`},
		{"delete a variable", http.MethodDelete, "/v1/secrets/sec-variable", ""},
	}

	t.Run("secrets:write alone writes no variable", func(t *testing.T) {
		t.Parallel()
		srv, writes := boundaryServer(t, domain.APIKey{
			ID: "key-1", ProjectID: "proj-a", Scopes: []string{domain.ScopeSecretsWrite},
		})

		for _, write := range writesOf {
			got := serveWithAPIKey(srv, write.method, write.url, write.body)
			assert.Equal(t, http.StatusForbidden, got.Code, "%s: %s", write.name, got.Body.String())
		}
		assert.Zero(t, writes.secrets)
	})

	t.Run("jobs:write with secrets:write writes them", func(t *testing.T) {
		t.Parallel()
		srv, writes := boundaryServer(t, domain.APIKey{
			ID: "key-1", ProjectID: "proj-a", Scopes: []string{domain.ScopeSecretsWrite, domain.ScopeJobsWrite},
		})

		for _, write := range writesOf {
			got := serveWithAPIKey(srv, write.method, write.url, write.body)
			assert.Less(t, got.Code, http.StatusMultipleChoices, "%s: %s", write.name, got.Body.String())
		}
		assert.Equal(t, len(writesOf), writes.secrets)
	})

	t.Run("a job's secret still needs secrets:write only", func(t *testing.T) {
		t.Parallel()
		srv, writes := boundaryServer(t, domain.APIKey{
			ID: "key-1", ProjectID: "proj-a", Scopes: []string{domain.ScopeSecretsWrite},
		})

		created := serveWithAPIKey(srv, http.MethodPost, "/v1/secrets",
			`{"project_id":"proj-a","job_id":"job-1","secret_key":"API_TOKEN","value":"one"}`)
		assert.Less(t, created.Code, http.StatusMultipleChoices, created.Body.String())
		removed := serveWithAPIKey(srv, http.MethodDelete, "/v1/secrets/sec-job", "")
		assert.Less(t, removed.Code, http.StatusMultipleChoices, removed.Body.String())
		assert.Equal(t, 2, writes.secrets)
	})
}
