//go:build integration

package access_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/testutil"
)

// Deleting a custom role takes away what the role gave, and nothing else: a resource or tag grant was
// given to the person, not to the role, and stays until somebody deletes it.
func TestDeletedRoleKeepsTheGrantsOfItsMembers_ACC264(t *testing.T) {
	f := newAccessFixture(t)
	ctx := t.Context()
	project, scope := f.project(t, "org-role-delete")
	f.member(t, "org-role-delete", "alice")
	roles := access.Roles{Store: f.q}
	role := &domain.ProjectRole{ProjectID: project.ID, Name: "billing", Permissions: []string{domain.PermissionJobsRead}}
	require.NoError(t, f.q.CreateProjectRole(ctx, role))
	require.NoError(t, roles.Assign(ctx, &domain.ProjectMemberRole{ProjectID: project.ID, UserID: "alice", RoleID: role.ID}))
	require.NoError(t, f.q.CreateResourcePolicy(ctx, &domain.ResourcePolicy{
		ProjectID: project.ID, ResourceType: "job", ResourceID: testutil.ID("job"), UserID: "alice",
		Actions: []string{domain.PermissionJobsWrite},
	}))
	require.NoError(t, f.q.CreateTagPolicy(ctx, &domain.TagPolicy{
		ProjectID: project.ID, ResourceType: "job", TagKey: "team", TagValue: "billing", UserID: "alice",
		Actions: []string{domain.PermissionJobsWrite},
	}))
	held, err := f.q.GetUserPermissionsScoped(ctx, scope, "alice")
	require.NoError(t, err)
	require.Equal(t, []string{domain.PermissionJobsRead}, held)

	require.NoError(t, roles.Delete(ctx, scope, role.ID))

	held, err = f.q.GetUserPermissionsScoped(ctx, scope, "alice")
	require.NoError(t, err)
	assert.Empty(t, held, "what the role gave ends with it")
	assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM resource_policies WHERE project_id = $1 AND user_id = 'alice'`, project.ID))
	assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM tag_policies WHERE project_id = $1 AND user_id = 'alice'`, project.ID))
}
