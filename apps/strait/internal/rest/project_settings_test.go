package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestGetProjectSettings_InternalSecret_SameOrgAllowed(t *testing.T) {
	t.Parallel()
	orgs := map[string]string{
		"proj-A": "org-A",
	}
	srv := newUsageTestServer(t, withProjectOrgs(&APIStoreMock{}, orgs), &mockCostService{})
	req := internalSecretRequestWithProject(http.MethodGet, "/v2/settings/general", "", "proj-A")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(
		t, http.StatusOK, w.Code,
	)
}

func TestGetProjectSettings_APIKey_SameOrgAllowed(t *testing.T) {
	t.Parallel()
	orgs := map[string]string{
		"proj-A": "org-A",
	}
	srv := newUsageTestServer(t, withProjectOrgs(&APIStoreMock{}, orgs), &mockCostService{})
	req := apiKeyRequest(http.MethodGet, "/v2/settings/general", "", "proj-A")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(
		t, http.StatusOK, w.Code,
	)
}

func TestUpdateProjectSettings_InternalSecret_SameOrgAllowed(t *testing.T) {
	t.Parallel()
	orgs := map[string]string{
		"proj-A": "org-A",
	}
	srv := newUsageTestServer(t, withProjectOrgs(&APIStoreMock{}, orgs), &mockCostService{})
	body := `{"max_key_lifetime_days":30}`
	req := internalSecretRequestWithProject(http.MethodPatch, "/v2/settings/general", body, "proj-A")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.NotEqual(t, http.StatusForbidden,
		w.Code,
	)
}

func TestGetProjectSettings_NoProjectContext_Refused(t *testing.T) {
	t.Parallel()
	orgs := map[string]string{"proj-A": "org-A"}
	srv := newUsageTestServer(t, withProjectOrgs(&APIStoreMock{}, orgs), &mockCostService{})
	req := authedRequest(http.MethodGet, "/v2/settings/general", "")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(
		t, http.StatusBadRequest,
		w.Code)
}

func TestUpdateProjectSettings_InvalidBody_BadRequest(t *testing.T) {
	t.Parallel()
	orgs := map[string]string{"proj-A": "org-A"}
	srv := newUsageTestServer(t, withProjectOrgs(&APIStoreMock{}, orgs), &mockCostService{})
	req := internalSecretRequestWithProject(http.MethodPatch, "/v2/settings/general", "not-json", "proj-A")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(
		t, http.StatusBadRequest,
		w.Code,
	)
}

// The settings are of the caller's project: no part of a request names another one.
func TestProjectSettings_AnotherProjectCannotBeNamed_PROJ017(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ method, body string }{
		{http.MethodGet, ""},
		{http.MethodPatch, `{"max_key_lifetime_days":30}`},
	} {
		t.Run("PROJ-017 "+tc.method, func(t *testing.T) {
			t.Parallel()
			var touched []string
			srv := newUsageTestServer(t, withProjectOrgs(&APIStoreMock{
				GetProjectSettingsFunc: func(_ context.Context, scope store.ProjectScope) (domain.ProjectSettings, error) {
					touched = append(touched, scope.ProjectID())
					return domain.DefaultProjectSettings(scope.ProjectID()), nil
				},
				UpdateProjectSettingsFunc: func(_ context.Context, scope store.ProjectScope, _ domain.ProjectSettingsPatch) error {
					touched = append(touched, scope.ProjectID())
					return nil
				},
			}, map[string]string{"proj-A": "org-A", "proj-B": "org-B"}), &mockCostService{})
			w := httptest.NewRecorder()
			req := apiKeyRequest(tc.method, "/v2/settings/general?project_id=proj-B", tc.body, "proj-A")
			req.Header.Set("X-Project-Id", "proj-A")
			srv.ServeHTTP(w, req)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			require.NotEmpty(t, touched)
			require.NotContains(t, touched, "proj-B")
		})
	}
}
