//go:build integration

package api

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// The removal runs as the application role, whose row level security has to let it reach the
// member's policies.
func TestRemovingAMemberEndsTheirPolicies_ACC119(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "member-removal")
	require.NoError(t, api.admin.SeedProjectSystemRoles(ctx, projectID))
	var viewer string
	require.NoError(t, api.db.Pool.QueryRow(ctx,
		`SELECT id::text FROM project_roles WHERE project_id = $1 AND name = 'viewer'`, projectID).Scan(&viewer))
	for _, user := range []string{"user-leaves", "user-stays"} {
		rec := api.internal(http.MethodPut, "/v1/organizations/org-member-removal/members/"+user, "", `{"role":"member"}`)
		require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
		rec = api.internal(http.MethodPost, "/v1/members", projectID, `{"user_id":"`+user+`","role_id":"`+viewer+`"}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		require.NoError(t, api.admin.CreateResourcePolicy(ctx, &domain.ResourcePolicy{
			ProjectID: projectID, ResourceType: "job", ResourceID: testutil.ID("job"), UserID: user, Actions: []string{domain.ScopeJobsWrite},
		}))
		require.NoError(t, api.admin.CreateTagPolicy(ctx, &domain.TagPolicy{
			ProjectID: projectID, ResourceType: "job", UserID: user, TagKey: "team", Actions: []string{domain.ScopeJobsWrite},
		}))
	}

	rec := api.internal(http.MethodDelete, "/v1/members/user-leaves", projectID, "")
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())

	for _, table := range []string{"project_member_roles", "resource_policies", "tag_policies"} {
		held := `SELECT count(*) FROM ` + table + ` WHERE project_id = $1 AND user_id = $2`
		assert.Zero(t, api.count(t, held, projectID, "user-leaves"), table)
		assert.Equal(t, 1, api.count(t, held, projectID, "user-stays"), table)
	}
}
