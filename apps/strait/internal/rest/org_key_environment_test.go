package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/store"
)

const (
	orgKeyHome    = "proj-home"
	orgKeySibling = "proj-sibling"
	orgKeyForeign = "proj-foreign"
	orgKeyRaw     = "strait_org_key_projects"
)

// orgKeyProjectStore holds a key of orgID in orgKeyHome, two projects of org-1
// and one of org-2.
func orgKeyProjectStore(orgID, environmentID string, scopes ...string) *APIStoreMock {
	orgs := map[string]string{orgKeyHome: "org-1", orgKeySibling: "org-1", orgKeyForeign: "org-2"}
	return &APIStoreMock{
		GetAPIKeyByHashFunc: func(context.Context, string) (*domain.APIKey, error) {
			return &domain.APIKey{
				ID: "key-1", ProjectID: orgKeyHome, OrgID: orgID, EnvironmentID: environmentID, Scopes: scopes,
			}, nil
		},
		GetProjectFunc: func(_ context.Context, scope store.ProjectScope) (*domain.Project, error) {
			org, ok := orgs[scope.ProjectID()]
			if !ok {
				return nil, store.ErrProjectNotFound
			}
			return &domain.Project{ID: scope.ProjectID(), OrgID: org}, nil
		},
		ResolveOrgScopeFunc: func(_ context.Context, orgID string) (store.OrgScope, error) {
			var ids []string
			for id, org := range orgs {
				if org == orgID {
					ids = append(ids, id)
				}
			}
			return store.NewOrgScope(orgID, ids...)
		},
		ListProjectsByOrgFunc: func(_ context.Context, org store.OrgScope) ([]domain.Project, error) {
			return []domain.Project{{ID: orgKeyHome, OrgID: org.OrgID()}, {ID: orgKeySibling, OrgID: org.OrgID()}}, nil
		},
	}
}

func orgKeyCall(t *testing.T, ms *APIStoreMock, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	r := httptest.NewRequestWithContext(t.Context(), method, path, nil)
	r.Header.Set("Authorization", "Bearer "+orgKeyRaw)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)
	return w
}

// An organization key bound to one environment must not read what every
// project of the organization holds.
func TestOrganizationReadsRefuseEnvironmentKeys_ACC137(t *testing.T) {
	t.Parallel()
	for _, path := range []string{"/v2/organizations/org-1/runs", "/v2/organizations/org-1/jobs"} {
		ms := orgKeyProjectStore("org-1", "env-a", domain.PermissionRunsRead, domain.PermissionJobsRead)

		w := orgKeyCall(t, ms, http.MethodGet, path)

		assert.Equal(t, http.StatusForbidden, w.Code, "%s: %s", path, w.Body.String())
		assert.Empty(t, ms.ListRunsByOrgCalls(), path)
		assert.Empty(t, ms.ListJobsByOrgCalls(), path)
	}
}

// An organization key bound to one environment must not read what the whole
// organization used, or the thresholds it watches that with.
func TestOrganizationUsageReadsRefuseEnvironmentKeys_ACC137(t *testing.T) {
	t.Parallel()
	const window = "?from=2026-01-01&to=2026-01-31"
	paths := []string{
		"/v2/organizations/org-1/usage-history" + window,
		"/v2/organizations/org-1/usage-by-project" + window,
		"/v2/organizations/org-1/usage-export" + window,
		"/v2/organizations/org-1/usage-anomalies",
		"/v2/organizations/org-1/anomaly-settings",
	}
	read := func(t *testing.T, environmentID, path string) int {
		t.Helper()
		srv := newUsageTestServerFull(t, usageTestServerOpts{
			store:   orgKeyProjectStore("org-1", environmentID, domain.PermissionUsageRead),
			costSvc: &mockCostService{}, anomalySvc: &mockAnomalyService{},
		})
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer "+orgKeyRaw)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		return w.Code
	}

	for _, path := range paths {
		assert.Equal(t, http.StatusForbidden, read(t, "env-a", path), path)
		assert.Equal(t, http.StatusOK, read(t, "", path), path)
	}
}
