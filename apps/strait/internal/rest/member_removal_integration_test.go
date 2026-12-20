//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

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
		rec := api.internal(http.MethodPut, "/v2/instance/organizations/org-member-removal/members/"+user, "", memberBody("member"))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		rec = api.internal(http.MethodPut, "/v2/members/"+user, projectID, `{"role_id":"`+viewer+`"}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		require.NoError(t, api.admin.CreateResourcePolicy(ctx, &domain.ResourcePolicy{
			ProjectID: projectID, ResourceType: "job", ResourceID: testutil.ID("job"), UserID: user, Actions: []string{domain.PermissionJobsWrite},
		}))
		require.NoError(t, api.admin.CreateTagPolicy(ctx, &domain.TagPolicy{
			ProjectID: projectID, ResourceType: "job", UserID: user, TagKey: "team", Actions: []string{domain.PermissionJobsWrite},
		}))
	}

	rec := api.internal(http.MethodDelete, "/v2/members/user-leaves", projectID, "")
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())

	for _, table := range []string{"project_member_roles", "resource_policies", "tag_policies"} {
		held := `SELECT count(*) FROM ` + table + ` WHERE project_id = $1 AND user_id = $2`
		assert.Zero(t, api.count(t, held, projectID, "user-leaves"), table)
		assert.Equal(t, 1, api.count(t, held, projectID, "user-stays"), table)
	}
}

// memberBody is the body of a change of one member, read now by the caller. A removal has no role.
func memberBody(role string) string {
	body := map[string]any{"read_at": time.Now().UTC()}
	if role != "" {
		body["role"] = role
	}
	raw, err := json.Marshal(body)
	if err != nil {
		panic(err)
	}
	return string(raw)
}
