package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// Suspension, organization membership, and the organization listings are platform
// routes. A request that names no project is the platform itself; one that names
// a project acts for that project and reaches nothing outside its organization.
func TestSecurityPlatformRoutesStayInCallerOrganization(t *testing.T) {
	t.Parallel()

	const (
		orgA         = "01890000-0000-7000-8000-00000000000a"
		orgB         = "01890000-0000-7000-8000-00000000000b"
		projA, projB = "proj-a", "proj-b"
		sibling      = "proj-a-sibling"
	)
	orgOf := map[string]string{projA: orgA, sibling: orgA, projB: orgB}

	// reached counts the store calls that change or list organization data.
	newStore := func(reached *int) *APIStoreMock {
		return &APIStoreMock{
			GetProjectFunc: func(_ context.Context, scope store.ProjectScope) (*domain.Project, error) {
				return &domain.Project{ID: scope.ProjectID(), OrgID: orgOf[scope.ProjectID()]}, nil
			},
			SetProjectSuspendedFunc: func(_ context.Context, scope store.ProjectScope, _ bool) (*domain.Project, error) {
				*reached++
				return &domain.Project{ID: scope.ProjectID(), OrgID: orgOf[scope.ProjectID()]}, nil
			},
			ResolveOrgScopeFunc: func(_ context.Context, orgID string) (store.OrgScope, error) {
				if orgID == orgA {
					return store.NewOrgScope(orgID, projA, sibling)
				}
				return store.NewOrgScope(orgID, projB)
			},
			AddOrgMemberFunc: func(context.Context, store.OrgScope, string, domain.OrgRole, time.Time) error {
				*reached++
				return nil
			},
			RemoveOrgMemberFunc: func(context.Context, store.OrgScope, string, time.Time) error {
				*reached++
				return nil
			},
			SyncOrgMembersFunc: func(context.Context, store.OrgScope, []domain.OrgMember, time.Time) ([]string, error) {
				*reached++
				return nil, nil
			},
			ListRunsByOrgFunc: func(context.Context, store.OrgScope, int, *domain.PageCursor) ([]domain.JobRun, error) {
				*reached++
				return nil, nil
			},
			ListJobsByOrgFunc: func(context.Context, store.OrgScope, int, *domain.PageCursor) ([]domain.Job, error) {
				*reached++
				return nil, nil
			},
			ListProjectsByOrgFunc: func(context.Context, store.OrgScope) ([]domain.Project, error) {
				*reached++
				return nil, nil
			},
		}
	}

	routes := []struct {
		method, path, body string
		success            int
	}{
		{method: http.MethodPost, path: "/v2/instance/projects/" + projA + "/suspend", success: http.StatusOK},
		{method: http.MethodPost, path: "/v2/instance/projects/" + projA + "/resume", success: http.StatusOK},
		{method: http.MethodPut, path: "/v2/instance/organizations/" + orgA + "/members/user-1", success: http.StatusOK},
		{method: http.MethodDelete, path: "/v2/instance/organizations/" + orgA + "/members/user-1", success: http.StatusNoContent},
		{
			method: http.MethodPut, path: "/v2/instance/organizations/" + orgA + "/members",
			body: `{"members":[{"user_id":"user-1","role":"owner"}]}`, success: http.StatusOK,
		},
		{method: http.MethodGet, path: "/v2/organizations/" + orgA + "/runs", success: http.StatusOK},
		{method: http.MethodGet, path: "/v2/organizations/" + orgA + "/jobs", success: http.StatusOK},
		{method: http.MethodGet, path: "/v2/projects?organization_id=" + orgA, success: http.StatusOK},
	}

	for _, route := range routes {
		serve := func(t *testing.T, callerProject string) (*httptest.ResponseRecorder, int) {
			t.Helper()
			reached := 0
			w := httptest.NewRecorder()
			newTestServer(t, newStore(&reached), &mockQueue{}, nil).
				ServeHTTP(w, authedProjectRequest(route.method, route.path, route.body, callerProject))
			return w, reached
		}

		t.Run("SEC-004 "+route.method+" "+route.path+" for a project of another organization", func(t *testing.T) {
			t.Parallel()
			w, reached := serve(t, projB)

			require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
			assert.Zero(t, reached)
		})

		for name, caller := range map[string]string{"no project": "", "a project of the organization": sibling} {
			t.Run("SEC-004 "+route.method+" "+route.path+" for "+name, func(t *testing.T) {
				t.Parallel()
				w, reached := serve(t, caller)

				require.Equal(t, route.success, w.Code, w.Body.String())
				assert.Equal(t, 1, reached)
			})
		}
	}
}

// A request that names a project reads only that project's organization, also on the routes
// that name the organization in the query.
func TestSecurityOrgQueryReadsStayInCallerOrganization(t *testing.T) {
	t.Parallel()

	const (
		orgA    = "01890000-0000-7000-8000-00000000000a"
		orgB    = "01890000-0000-7000-8000-00000000000b"
		projB   = "proj-b"
		sibling = "proj-a-sibling"
		period  = "?from=2026-01-01&to=2026-01-31"
	)
	orgOf := map[string]string{sibling: orgA, projB: orgB}
	newStore := func() *APIStoreMock {
		return &APIStoreMock{
			GetProjectFunc: func(_ context.Context, scope store.ProjectScope) (*domain.Project, error) {
				return &domain.Project{ID: scope.ProjectID(), OrgID: orgOf[scope.ProjectID()]}, nil
			},
			ResolveOrgScopeFunc: func(_ context.Context, orgID string) (store.OrgScope, error) {
				if orgID == orgA {
					return store.NewOrgScope(orgID, sibling)
				}
				return store.NewOrgScope(orgID, projB)
			},
			ListAPIKeysByOrgFunc: func(context.Context, string, int, *domain.PageCursor) ([]domain.APIKey, error) {
				return nil, nil
			},
		}
	}

	paths := []string{
		"/v2/organizations/" + orgA + "/usage-history" + period,
		"/v2/organizations/" + orgA + "/usage-by-project" + period,
		"/v2/organizations/" + orgA + "/usage-export" + period,
		"/v2/api-keys?organization_id=" + orgA,
	}
	for _, path := range paths {
		serve := func(t *testing.T, callerProject string) *httptest.ResponseRecorder {
			t.Helper()
			w := httptest.NewRecorder()
			newUsageTestServer(t, newStore(), &mockCostService{}).
				ServeHTTP(w, authedProjectRequest(http.MethodGet, path, "", callerProject))
			return w
		}

		t.Run("SEC-004 GET "+path+" for a project of another organization", func(t *testing.T) {
			t.Parallel()
			w := serve(t, projB)

			require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
		})

		for name, caller := range map[string]string{"no project": "", "a project of the organization": sibling} {
			t.Run("SEC-004 GET "+path+" for "+name, func(t *testing.T) {
				t.Parallel()
				w := serve(t, caller)

				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			})
		}
	}
}
