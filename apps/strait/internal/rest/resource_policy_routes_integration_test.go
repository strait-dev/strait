//go:build integration

package rest

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestResourcePolicies_REST572 gives a person without a role policies on one job, one pipeline and one run of each
// kind. Each opens the routes of exactly that one.
func TestResourcePolicies_REST572(t *testing.T) {
	k := newKindRuns(t)
	as := signIn(t, k.appRoleAPI)
	project := roleProject{appRoleAPI: k.appRoleAPI, id: k.project}
	send := func(method, path, body string) int {
		rec := as(project, "guest", method, path, body)
		return rec.Code
	}
	role := &domain.ProjectRole{ProjectID: k.project, Name: "nothing", Permissions: []string{domain.PermissionSecretsRead}}
	require.NoError(t, k.admin.CreateProjectRole(t.Context(), role))
	rec := k.internal(http.MethodPut, "/v2/instance/organizations/org-run-kinds/members/guest", "", memberBody("member"))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.NoError(t, k.admin.AssignMemberRole(t.Context(), &domain.ProjectMemberRole{ProjectID: k.project, UserID: "guest", RoleID: role.ID}))
	allow := func(resourceType, id string, actions ...string) {
		require.NoError(t, k.admin.CreateResourcePolicy(t.Context(), &domain.ResourcePolicy{
			ProjectID: k.project, ResourceType: resourceType, ResourceID: id, UserID: "guest", Actions: actions,
		}))
		k.srv.permCache = nil
	}

	for name, c := range map[string]struct {
		resourceType, id, path string
		action                 string
	}{
		"a job":      {"job", k.job.ID, "/v2/jobs/" + k.job.ID, domain.PermissionJobsRead},
		"a pipeline": {"pipeline", k.pipeline, "/v2/pipelines/" + k.pipeline, domain.PermissionPipelinesRead},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, http.StatusForbidden, send(http.MethodGet, c.path, ""))
			allow(c.resourceType, c.id, c.action)
			assert.Equal(t, http.StatusOK, send(http.MethodGet, c.path, ""))
			assert.Equal(t, http.StatusForbidden, send(http.MethodDelete, c.path, ""), "the policy holds no other permission")
		})
	}

	for kind := range allRunKinds {
		t.Run("a "+string(kind)+" run", func(t *testing.T) {
			named, other := k.run(t, kind), k.run(t, kind)
			require.Equal(t, http.StatusForbidden, send(http.MethodGet, "/v2/runs/"+named, ""))
			allow("run", named, domain.PermissionRunsRead)
			assert.Equal(t, http.StatusOK, send(http.MethodGet, "/v2/runs/"+named, ""))
			assert.Equal(t, http.StatusOK, send(http.MethodGet, "/v2/runs/"+named+"/events", ""))
			assert.Equal(t, http.StatusForbidden, send(http.MethodPost, "/v2/runs/"+named+"/cancel", ""), "to read is not to cancel")
			assert.Equal(t, http.StatusForbidden, send(http.MethodPost, "/v2/runs/"+named+"/replay", `{"from":"start"}`))
			assert.Equal(t, http.StatusForbidden, send(http.MethodGet, "/v2/runs/"+other, ""), "the policy is on one run")

			acted := k.ended(t, kind, domain.RunStateCompleted)
			allow("run", acted, domain.PermissionRunsWrite)
			assert.Equal(t, http.StatusCreated, send(http.MethodPost, "/v2/runs/"+acted+"/replay", `{"from":"start"}`))
			assert.Equal(t, http.StatusForbidden, send(http.MethodPost, "/v2/runs/"+k.ended(t, kind, domain.RunStateCompleted)+"/replay", `{"from":"start"}`))
			assert.Equal(t, http.StatusForbidden, send(http.MethodGet, "/v2/runs", ""), "a policy on runs opens no list")
		})
	}
}
