//go:build integration

package access_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// The project condition of each access query holds without row level security: the fixture's queries run on a role
// that bypasses it, so only the query itself keeps the two projects apart.
func TestAccessQueriesKeepProjectsApartByThemselves(t *testing.T) {
	f := newAccessFixture(t)
	ctx := t.Context()
	project, scope := f.project(t, "org-fence-a")
	other, foreign := f.project(t, "org-fence-b")
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM pg_roles WHERE rolname = current_user AND (rolsuper OR rolbypassrls)`),
		"row level security must not answer for the queries here")

	const user = "user-fence"
	f.member(t, "org-fence-a", user)
	role := &domain.ProjectRole{ProjectID: project.ID, Name: "deployer", Permissions: []string{domain.PermissionJobsRead}}
	require.NoError(t, f.q.CreateProjectRole(ctx, role))
	require.NoError(t, f.q.AssignMemberRole(ctx, &domain.ProjectMemberRole{ProjectID: project.ID, UserID: user, RoleID: role.ID}))
	resource := &domain.ResourcePolicy{
		ProjectID: project.ID, ResourceType: "job", ResourceID: "job-fence", UserID: user, Actions: []string{domain.PermissionJobsWrite},
	}
	require.NoError(t, f.q.CreateResourcePolicy(ctx, resource))
	tag := &domain.TagPolicy{
		ProjectID: project.ID, ResourceType: "job", UserID: user, TagKey: "team", TagValue: "a", Actions: []string{domain.PermissionJobsWrite},
	}
	require.NoError(t, f.q.CreateTagPolicy(ctx, tag))

	t.Run("ACC-240 a role of another project is not changed or deleted", func(t *testing.T) {
		edit := *role
		edit.Name = "renamed"
		require.ErrorIs(t, f.q.UpdateProjectRole(ctx, foreign, &edit), store.ErrRoleNotFound)
		require.ErrorIs(t, f.q.DeleteProjectRole(ctx, foreign, role.ID), store.ErrRoleNotFound)
		kept, err := f.q.GetProjectRole(ctx, scope, role.ID)
		require.NoError(t, err)
		assert.Equal(t, "deployer", kept.Name)
	})

	t.Run("ACC-240 a member of another project is not read or removed", func(t *testing.T) {
		require.ErrorIs(t, f.q.RemoveMemberRole(ctx, other.ID, user), store.ErrMemberNotFound)
		members, err := f.q.ListProjectMembersScoped(ctx, foreign, 50, nil)
		require.NoError(t, err)
		assert.Empty(t, members)
		held, err := f.q.GetUserPermissionsScoped(ctx, foreign, user)
		require.NoError(t, err)
		assert.Empty(t, held)
		held, err = f.q.GetUserPermissionsScoped(ctx, scope, user)
		require.NoError(t, err)
		assert.Equal(t, []string{domain.PermissionJobsRead}, held)
	})

	t.Run("ACC-240 a resource policy of another project is not read or deleted", func(t *testing.T) {
		_, _, err := f.q.DeleteResourcePolicy(ctx, other.ID, resource.ID)
		require.ErrorIs(t, err, store.ErrResourcePolicyNotFound)
		listed, err := f.q.ListResourcePoliciesScoped(ctx, foreign, "job", "job-fence", 50, nil)
		require.NoError(t, err)
		assert.Empty(t, listed)
		actions, err := f.q.GetResourcePoliciesScoped(ctx, foreign, "job", "job-fence", user)
		require.NoError(t, err)
		assert.Empty(t, actions)
		actions, err = f.q.GetResourcePoliciesScoped(ctx, scope, "job", "job-fence", user)
		require.NoError(t, err)
		assert.Equal(t, []string{domain.PermissionJobsWrite}, actions)
	})

	t.Run("ACC-240 a tag policy of another project is not read or deleted", func(t *testing.T) {
		_, _, err := f.q.DeleteTagPolicy(ctx, other.ID, tag.ID)
		require.ErrorIs(t, err, store.ErrTagPolicyNotFound)
		listed, err := f.q.ListTagPoliciesScoped(ctx, foreign, "job", user, 50, nil)
		require.NoError(t, err)
		assert.Empty(t, listed)
		tags := map[string]string{"team": "a"}
		actions, err := f.q.GetTagPolicyActionsScoped(ctx, foreign, "job", user, tags)
		require.NoError(t, err)
		assert.Empty(t, actions)
		actions, err = f.q.GetTagPolicyActionsScoped(ctx, scope, "job", user, tags)
		require.NoError(t, err)
		assert.Equal(t, []string{domain.PermissionJobsWrite}, actions)
	})
}
