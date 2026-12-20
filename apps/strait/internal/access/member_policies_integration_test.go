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

// A member who is removed from a project and added again later starts with the new role only. Nobody
// else loses a policy, and neither does a member whose removal is refused.
func TestRemovedMemberLosesTheirPolicies_ACC119(t *testing.T) {
	f := newAccessFixture(t)
	ctx := t.Context()
	project, _ := f.project(t, "org-policy-removal")
	other, _ := f.project(t, "org-policy-removal-other")
	f.member(t, "org-policy-removal", "alice", "bob")
	f.member(t, "org-policy-removal-other", "alice")
	roles := access.Roles{Store: f.q}
	assign := func(projectID, user, role string) {
		require.NoError(t, roles.Assign(ctx,
			&domain.ProjectMemberRole{ProjectID: projectID, UserID: user, RoleID: f.roleID(t, projectID, role)}))
	}
	grant := func(projectID, user string) {
		require.NoError(t, f.q.CreateResourcePolicy(ctx, &domain.ResourcePolicy{
			ProjectID: projectID, ResourceType: "job", ResourceID: testutil.ID("job"), UserID: user,
			Actions: []string{domain.PermissionJobsWrite},
		}))
		require.NoError(t, f.q.CreateTagPolicy(ctx, &domain.TagPolicy{
			ProjectID: projectID, ResourceType: "job", TagKey: "team", TagValue: "billing", UserID: user,
			Actions: []string{domain.PermissionJobsWrite},
		}))
	}
	policies := func(projectID, user string) int {
		return f.count(t, `SELECT (SELECT count(*) FROM resource_policies WHERE project_id = $1 AND user_id = $2)
			+ (SELECT count(*) FROM tag_policies WHERE project_id = $1 AND user_id = $2)`, projectID, user)
	}
	assign(project.ID, "bob", "admin")
	assign(project.ID, "alice", "viewer")
	assign(other.ID, "alice", "viewer")
	grant(project.ID, "alice")
	grant(project.ID, "bob")
	grant(other.ID, "alice")

	require.ErrorIs(t, roles.Remove(ctx, project.ID, "bob"), access.ErrLastAdmin)
	require.NoError(t, roles.Remove(ctx, project.ID, "alice"))
	assign(project.ID, "alice", "viewer")

	assert.Zero(t, policies(project.ID, "alice"), "the grants of the first membership ended with it")
	assert.Equal(t, 2, policies(project.ID, "bob"), "a refused removal keeps the member's policies")
	assert.Equal(t, 2, policies(other.ID, "alice"), "the member keeps what they hold in another project")
}
