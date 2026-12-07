package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Suspension and organization membership are platform routes. A request that
// names no project is the platform itself; one that names a project acts for
// that project and reaches nothing outside its organization.
func TestSecurityPlatformRoutesStayInCallerOrganization(t *testing.T) {
	t.Parallel()

	const (
		orgA, orgB   = "org-a", "org-b"
		projA, projB = "proj-a", "proj-b"
		sibling      = "proj-a-sibling"
	)
	orgOf := map[string]string{projA: orgA, sibling: orgA, projB: orgB}

	newStore := func(changes *int) *APIStoreMock {
		return &APIStoreMock{
			GetProjectFunc: func(_ context.Context, scope store.ProjectScope) (*domain.Project, error) {
				return &domain.Project{ID: scope.ProjectID(), OrgID: orgOf[scope.ProjectID()]}, nil
			},
			SetProjectSuspendedFunc: func(_ context.Context, scope store.ProjectScope, _ bool) (*domain.Project, error) {
				*changes++
				return &domain.Project{ID: scope.ProjectID(), OrgID: orgOf[scope.ProjectID()]}, nil
			},
			ResolveOrgScopeFunc: func(_ context.Context, orgID string) (store.OrgScope, error) {
				if orgID == orgA {
					return store.NewOrgScope(orgID, projA, sibling)
				}
				return store.NewOrgScope(orgID, projB)
			},
			AddOrgMemberFunc: func(context.Context, store.OrgScope, string, domain.OrgRole) error {
				*changes++
				return nil
			},
			RemoveOrgMemberFunc: func(context.Context, store.OrgScope, string) error {
				*changes++
				return nil
			},
			SyncOrgMembersFunc: func(context.Context, store.OrgScope, []domain.OrgMember) ([]string, error) {
				*changes++
				return nil, nil
			},
		}
	}

	routes := []struct {
		method, path, body string
		success            int
	}{
		{method: http.MethodPut, path: "/v1/projects/" + projA + "/suspension", success: http.StatusOK},
		{method: http.MethodDelete, path: "/v1/projects/" + projA + "/suspension", success: http.StatusOK},
		{method: http.MethodPut, path: "/v1/organizations/" + orgA + "/members/user-1", success: http.StatusNoContent},
		{method: http.MethodDelete, path: "/v1/organizations/" + orgA + "/members/user-1", success: http.StatusNoContent},
		{
			method: http.MethodPut, path: "/v1/organizations/" + orgA + "/members",
			body: `{"members":[{"user_id":"user-1","role":"owner"}]}`, success: http.StatusOK,
		},
	}

	for _, route := range routes {
		serve := func(t *testing.T, callerProject string) (*httptest.ResponseRecorder, int) {
			t.Helper()
			changes := 0
			w := httptest.NewRecorder()
			newTestServer(t, newStore(&changes), &mockQueue{}, nil).
				ServeHTTP(w, authedProjectRequest(route.method, route.path, route.body, callerProject))
			return w, changes
		}

		t.Run("SEC-004 "+route.method+" "+route.path+" for a project of another organization", func(t *testing.T) {
			t.Parallel()
			w, changes := serve(t, projB)

			require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
			assert.Zero(t, changes)
		})

		for name, caller := range map[string]string{"no project": "", "a project of the organization": sibling} {
			t.Run("SEC-004 "+route.method+" "+route.path+" for "+name, func(t *testing.T) {
				t.Parallel()
				w, changes := serve(t, caller)

				require.Equal(t, route.success, w.Code, w.Body.String())
				assert.Equal(t, 1, changes)
			})
		}
	}
}
