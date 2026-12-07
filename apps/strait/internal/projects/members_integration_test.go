//go:build integration

package projects_test

import (
	"testing"

	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// adminRoleID returns the id of a project's seeded admin role.
func (f serviceFixture) adminRoleID(t *testing.T, projectID string) string {
	t.Helper()
	var id string
	require.NoError(t, f.db.Pool.QueryRow(t.Context(),
		`SELECT id::text FROM project_roles WHERE project_id = $1 AND name = 'admin'`, projectID).Scan(&id))
	return id
}

func TestProjectMembers(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()
	first, _ := f.createProject(t, "org-members", "First")
	second, _ := f.createProject(t, "org-members", "Second")
	elsewhere, _ := f.createProject(t, "org-elsewhere", "Elsewhere")

	assign := func(projectID, userID string) error {
		return f.svc.AssignRole(ctx, &domain.ProjectMemberRole{
			ProjectID: projectID, UserID: userID, RoleID: f.adminRoleID(t, projectID),
		})
	}
	roles := func(projectID, userID string) int {
		return f.count(t, `SELECT COUNT(*) FROM project_member_roles WHERE project_id = $1 AND user_id = $2`, projectID, userID)
	}
	orgScope := func(t *testing.T, orgID string) store.OrgScope {
		t.Helper()
		scope, err := f.q.ResolveOrgScope(ctx, orgID)
		require.NoError(t, err)
		return scope
	}

	t.Run("PROJ-043 a user outside the organization gets no role", func(t *testing.T) {
		require.NoError(t, f.svc.AddMember(ctx, orgScope(t, "org-elsewhere"), "user-outsider", domain.OrgRoleMember))

		err := assign(first.ID, "user-outsider")

		require.ErrorIs(t, err, projects.ErrNotOrgMember)
		assert.Zero(t, roles(first.ID, "user-outsider"))
	})

	t.Run("PROJ-044 removing a user from the organization ends their roles there only", func(t *testing.T) {
		require.NoError(t, f.svc.AddMember(ctx, orgScope(t, "org-members"), "user-both", domain.OrgRoleMember))
		require.NoError(t, f.svc.AddMember(ctx, orgScope(t, "org-elsewhere"), "user-both", domain.OrgRoleMember))
		require.NoError(t, assign(first.ID, "user-both"))
		require.NoError(t, assign(second.ID, "user-both"))
		require.NoError(t, assign(elsewhere.ID, "user-both"))

		require.NoError(t, f.svc.RemoveMember(ctx, orgScope(t, "org-members"), "user-both"))

		assert.Zero(t, roles(first.ID, "user-both"))
		assert.Zero(t, roles(second.ID, "user-both"))
		assert.Equal(t, 1, roles(elsewhere.ID, "user-both"))
		require.ErrorIs(t, assign(first.ID, "user-both"), projects.ErrNotOrgMember)
		assert.Contains(t, f.topics(t, first.ID), "member.added")
		assert.Contains(t, f.topics(t, first.ID), "member.removed")
	})
}
