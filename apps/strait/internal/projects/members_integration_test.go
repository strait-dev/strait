//go:build integration

package projects_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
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
		require.NoError(t, f.svc.AddMember(ctx, orgScope(t, "org-elsewhere"), "user-outsider", domain.OrgRoleMember, time.Now()))

		err := assign(first.ID, "user-outsider")

		require.ErrorIs(t, err, projects.ErrNotOrgMember)
		assert.Zero(t, roles(first.ID, "user-outsider"))
	})

	t.Run("PROJ-044 removing a user from the organization ends their roles there only", func(t *testing.T) {
		require.NoError(t, f.svc.AddMember(ctx, orgScope(t, "org-members"), "user-both", domain.OrgRoleMember, time.Now()))
		require.NoError(t, f.svc.AddMember(ctx, orgScope(t, "org-elsewhere"), "user-both", domain.OrgRoleMember, time.Now()))
		require.NoError(t, assign(first.ID, "user-both"))
		require.NoError(t, assign(second.ID, "user-both"))
		require.NoError(t, assign(elsewhere.ID, "user-both"))

		require.NoError(t, f.svc.RemoveMember(ctx, orgScope(t, "org-members"), "user-both", time.Now()))

		assert.Zero(t, roles(first.ID, "user-both"))
		assert.Zero(t, roles(second.ID, "user-both"))
		assert.Equal(t, 1, roles(elsewhere.ID, "user-both"))
		require.ErrorIs(t, assign(first.ID, "user-both"), projects.ErrNotOrgMember)
		assert.Contains(t, f.topics(t, first.ID), "member.added")
		assert.Contains(t, f.topics(t, first.ID), "member.removed")
	})
}

// The member list the sign-in service sends replaces what Strait holds for that
// organization and for no other.
func TestSyncMembers(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()
	project, _ := f.createProject(t, "org-sync", "Synced")
	elsewhere, _ := f.createProject(t, "org-apart", "Apart")
	scope := func(t *testing.T, orgID string) store.OrgScope {
		t.Helper()
		resolved, err := f.q.ResolveOrgScope(ctx, orgID)
		require.NoError(t, err)
		return resolved
	}
	members := func(t *testing.T, orgID string) map[string]string {
		t.Helper()
		rows, err := f.db.Pool.Query(ctx, `SELECT user_id, role FROM org_members WHERE org_id = org_id_of($1)`, orgID)
		require.NoError(t, err)
		defer rows.Close()
		got := map[string]string{}
		for rows.Next() {
			var userID, role string
			require.NoError(t, rows.Scan(&userID, &role))
			got[userID] = role
		}
		require.NoError(t, rows.Err())
		return got
	}
	roles := func(projectID, userID string) int {
		return f.count(t, `SELECT COUNT(*) FROM project_member_roles WHERE project_id = $1 AND user_id = $2`, projectID, userID)
	}
	assign := func(t *testing.T, projectID, userID string) {
		t.Helper()
		require.NoError(t, f.svc.AssignRole(ctx, &domain.ProjectMemberRole{
			ProjectID: projectID, UserID: userID, RoleID: f.adminRoleID(t, projectID),
		}))
	}

	list := []domain.OrgMember{
		{UserID: "user-owner", Role: domain.OrgRoleOwner},
		{UserID: "user-leaving", Role: domain.OrgRoleMember},
	}
	apart := []domain.OrgMember{
		{UserID: "user-owner", Role: domain.OrgRoleMember},
		{UserID: "user-leaving", Role: domain.OrgRoleOwner},
	}
	removed, err := f.svc.SyncMembers(ctx, scope(t, "org-sync"), list, time.Now())
	require.NoError(t, err)
	require.Empty(t, removed)
	_, err = f.svc.SyncMembers(ctx, scope(t, "org-apart"), apart, time.Now())
	require.NoError(t, err)
	assign(t, project.ID, "user-leaving")
	assign(t, elsewhere.ID, "user-leaving")

	next := []domain.OrgMember{
		{UserID: "user-owner", Role: domain.OrgRoleAdmin},
		{UserID: "user-new", Role: domain.OrgRoleOwner},
	}
	removed, err = f.svc.SyncMembers(ctx, scope(t, "org-sync"), next, time.Now())
	require.NoError(t, err)

	assert.Equal(t, []string{"user-leaving"}, removed)
	assert.Equal(t, map[string]string{"user-owner": "admin", "user-new": "owner"}, members(t, "org-sync"))
	assert.Zero(t, roles(project.ID, "user-leaving"))
	assert.Equal(t, 1, roles(elsewhere.ID, "user-leaving"))
	assert.Equal(t, map[string]string{"user-owner": "member", "user-leaving": "owner"}, members(t, "org-apart"))

	events := len(f.topics(t, project.ID))
	removed, err = f.svc.SyncMembers(ctx, scope(t, "org-sync"), next, time.Now())
	require.NoError(t, err)
	assert.Empty(t, removed)
	assert.Equal(t, map[string]string{"user-owner": "admin", "user-new": "owner"}, members(t, "org-sync"))
	assert.Len(t, f.topics(t, project.ID), events, "a replay publishes nothing")

	t.Run("an organization with no project can be backfilled", func(t *testing.T) {
		_, err := f.svc.SyncMembers(ctx, scope(t, "org-without-projects"), list, time.Now())

		require.NoError(t, err)
		assert.Len(t, members(t, "org-without-projects"), 2)
	})
}
