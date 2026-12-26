//go:build integration

package access_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

func TestProjectRoles(t *testing.T) {
	f := newAccessFixture(t)
	ctx := t.Context()
	roles := access.Roles{Store: f.q}

	assign := func(projectID, userID, roleID string) error {
		return roles.Assign(ctx, &domain.ProjectMemberRole{ProjectID: projectID, UserID: userID, RoleID: roleID})
	}
	holds := func(projectID, userID, roleID string) bool {
		return f.count(t, `SELECT COUNT(*) FROM project_member_roles WHERE project_id = $1 AND user_id = $2 AND role_id = $3`,
			projectID, userID, roleID) == 1
	}

	t.Run("ACC-121 the only admin cannot be removed or demoted", func(t *testing.T) {
		project, _ := f.project(t, "org-last-admin")
		f.member(t, "org-last-admin", "alice", "bob")
		admin, viewer := f.roleID(t, project.ID, "admin"), f.roleID(t, project.ID, "viewer")
		require.NoError(t, assign(project.ID, "alice", admin))
		require.NoError(t, assign(project.ID, "bob", viewer))

		require.ErrorIs(t, roles.Remove(ctx, project.ID, "alice"), access.ErrLastAdmin)
		require.ErrorIs(t, assign(project.ID, "alice", viewer), access.ErrLastAdmin)
		assert.True(t, holds(project.ID, "alice", admin))

		// Another member is free to change, and a second admin frees the first.
		require.NoError(t, roles.Remove(ctx, project.ID, "bob"))
		require.NoError(t, assign(project.ID, "bob", admin))
		require.NoError(t, assign(project.ID, "alice", viewer))
	})

	t.Run("ACC-121 editing or deleting the only admin's role is refused", func(t *testing.T) {
		project, scope := f.project(t, "org-custom-admin")
		f.member(t, "org-custom-admin", "alice")
		owner := &domain.ProjectRole{ProjectID: project.ID, Name: "owners", Permissions: []string{domain.PermissionAll}}
		require.NoError(t, f.q.CreateProjectRole(ctx, owner))
		child := &domain.ProjectRole{ProjectID: project.ID, Name: "leads", Permissions: []string{domain.PermissionJobsRead}, ParentRoleID: owner.ID}
		require.NoError(t, f.q.CreateProjectRole(ctx, child))
		require.NoError(t, assign(project.ID, "alice", child.ID))

		narrowed := *owner
		narrowed.Permissions = []string{domain.PermissionJobsRead}
		require.ErrorIs(t, roles.Update(ctx, scope, &narrowed), access.ErrLastAdmin)
		require.ErrorIs(t, roles.Delete(ctx, scope, owner.ID), access.ErrLastAdmin)
		require.ErrorIs(t, roles.Delete(ctx, scope, child.ID), access.ErrLastAdmin)

		stored, err := f.q.GetProjectRole(ctx, scope, owner.ID)
		require.NoError(t, err)
		assert.Equal(t, []string{domain.PermissionAll}, stored.Permissions)
		assert.True(t, holds(project.ID, "alice", child.ID))
	})

	t.Run("ACC-121 two admins removing each other leave one", func(t *testing.T) {
		project, _ := f.project(t, "org-race")
		f.member(t, "org-race", "alice", "bob")
		admin := f.roleID(t, project.ID, "admin")
		require.NoError(t, assign(project.ID, "alice", admin))
		require.NoError(t, assign(project.ID, "bob", admin))

		var errAlice, errBob error
		wg := tasks.New(t)
		wg.Go(func() { errAlice = roles.Remove(ctx, project.ID, "alice") })
		wg.Go(func() { errBob = roles.Remove(ctx, project.ID, "bob") })
		wg.Wait()

		assert.Equal(t, 1, f.count(t, `SELECT COUNT(*) FROM project_member_roles WHERE project_id = $1`, project.ID))
		assert.NotEqual(t, (errAlice == nil), (errBob == nil), "alice: %v, bob: %v", errAlice, errBob)
	})

	t.Run("ACC-122 a user outside the organization gets no project role", func(t *testing.T) {
		project, _ := f.project(t, "org-inside")
		f.project(t, "org-outside")
		f.member(t, "org-outside", "mallory")

		err := assign(project.ID, "mallory", f.roleID(t, project.ID, "viewer"))

		require.ErrorIs(t, err, store.ErrNotOrgMember)
		assert.Zero(t, f.count(t, `SELECT COUNT(*) FROM project_member_roles WHERE project_id = $1`, project.ID))
	})
}
