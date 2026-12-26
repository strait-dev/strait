//go:build integration

package access_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/testutil"
)

// storedGrants reads a person's permissions from the database.
type storedGrants struct{ f accessFixture }

func (g storedGrants) RolePermissions(ctx context.Context, projectID, userID string) ([]string, error) {
	return g.f.q.GetUserPermissionsScoped(ctx, testutil.AccessProjectScope(projectID), userID)
}

func (g storedGrants) PolicyAllows(context.Context, string, string, string, access.Resource) bool {
	return false
}

func TestSessions(t *testing.T) {
	f := newAccessFixture(t)
	issuer := newTestIssuer(t)
	ctx := context.Background()

	project, _ := f.project(t, "org-sessions")
	foreign, _ := f.project(t, "org-sessions-foreign")
	f.member(t, "org-sessions", "user-admin", "user-sso", "user-leaver")
	for _, user := range []string{"user-admin", "user-leaver"} {
		require.NoError(t, f.q.AssignMemberRole(ctx, &domain.ProjectMemberRole{
			ProjectID: project.ID, UserID: user, RoleID: f.roleID(t, project.ID, "admin"),
		}))
	}

	authenticate := func(t *testing.T, userID, sessionID, projectID string, issued time.Time) (access.Actor, error) {
		t.Helper()
		authenticator := access.SessionAuthenticator{Verifier: issuer.verifier(), Store: f.q, Lockout: &openLockout{}}
		token := issuer.sign(t, "key-1", sessionClaims(userID, sessionID, issued))
		actor, _, err := authenticator.Authenticate(ctx, "10.0.0.1", token, projectID)
		return actor, err
	}
	may := func(actor access.Actor, permission string) error {
		return access.Authorize(ctx, storedGrants{f}, actor, access.Request{Permission: permission, ProjectID: actor.ProjectID})
	}

	t.Run("ACC-059 a member with a project role acts with that role", func(t *testing.T) {
		actor, err := authenticate(t, "user-admin", "session-admin", project.ID, time.Now())

		require.NoError(t, err)
		assert.Equal(t, access.KindUser, actor.Kind)
		assert.Equal(t, f.roleID(t, project.ID, "admin"), actor.RoleID)
		assert.NoError(t, may(actor, domain.PermissionJobsWrite))
	})

	t.Run("ACC-059 the session of one organization opens nothing in another", func(t *testing.T) {
		_, err := authenticate(t, "user-admin", "session-admin", foreign.ID, time.Now())
		require.ErrorIs(t, err, access.ErrForbidden)
	})

	t.Run("ACC-060 an expired session token is refused", func(t *testing.T) {
		_, err := authenticate(t, "user-admin", "session-admin", project.ID, time.Now().Add(-time.Hour))
		require.ErrorIs(t, err, access.ErrTokenInvalid)
	})

	t.Run("ACC-061 a signed out session stops at once and others keep working", func(t *testing.T) {
		_, err := authenticate(t, "user-admin", "session-signed-out", project.ID, time.Now())
		require.NoError(t, err)

		until := time.Now().Add(access.SessionRevocationTTL)
		require.NoError(t, f.q.RevokeSessions(ctx, []string{"session-signed-out", "session-signed-out"}, until))
		require.NoError(t, f.q.RevokeSessions(ctx, []string{"session-signed-out"}, until))

		_, err = authenticate(t, "user-admin", "session-signed-out", project.ID, time.Now())
		require.ErrorIs(t, err, access.ErrTokenInvalid)
		_, err = authenticate(t, "user-admin", "session-still-open", project.ID, time.Now())
		assert.NoError(t, err)
	})

	t.Run("ACC-061 a revocation no token can still need is dropped", func(t *testing.T) {
		require.NoError(t, f.q.RevokeSessions(ctx, []string{"session-long-gone"}, time.Now().Add(-time.Minute)))
		require.NoError(t, f.q.RevokeSessions(ctx, []string{"session-recent"}, time.Now().Add(time.Minute)))

		assert.Zero(t, f.count(t, `SELECT count(*) FROM revoked_sessions WHERE session_id = 'session-long-gone'`))
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM revoked_sessions WHERE session_id = 'session-recent'`))
	})

	t.Run("ACC-063 a member signed in through SSO has no project access until granted", func(t *testing.T) {
		actor, err := authenticate(t, "user-sso", "session-sso", project.ID, time.Now())
		require.NoError(t, err)
		assert.Empty(t, actor.RoleID)
		for _, permission := range domain.Permissions() {
			require.ErrorIs(t, may(actor, permission), access.ErrForbidden, permission)
		}

		require.NoError(t, f.q.AssignMemberRole(ctx, &domain.ProjectMemberRole{
			ProjectID: project.ID, UserID: "user-sso", RoleID: f.roleID(t, project.ID, "viewer"),
		}))
		actor, err = authenticate(t, "user-sso", "session-sso", project.ID, time.Now())

		require.NoError(t, err)
		assert.NotEmpty(t, actor.RoleID)
		require.NoError(t, may(actor, domain.PermissionJobsRead))
		assert.ErrorIs(t, may(actor, domain.PermissionJobsWrite), access.ErrForbidden)
	})

	t.Run("PROJ-044 removing a member from the organization ends their access", func(t *testing.T) {
		_, err := authenticate(t, "user-leaver", "session-leaver", project.ID, time.Now())
		require.NoError(t, err)
		org, err := f.q.ResolveOrgScope(ctx, "org-sessions")
		require.NoError(t, err)

		require.NoError(t, f.q.RemoveOrgMember(ctx, org, "user-leaver", time.Now()))

		_, err = authenticate(t, "user-leaver", "session-leaver", project.ID, time.Now())
		require.ErrorIs(t, err, access.ErrForbidden)
	})
}

func TestOrganizationManagement(t *testing.T) {
	f := newAccessFixture(t)
	ctx := t.Context()
	f.project(t, "org-managed")
	f.project(t, "org-neighbor")
	org, err := f.q.ResolveOrgScope(ctx, "org-managed")
	require.NoError(t, err)
	require.NoError(t, f.q.AddOrgMember(ctx, org, "user-admin", domain.OrgRoleAdmin, time.Now()))
	require.NoError(t, f.q.AddOrgMember(ctx, org, "user-plain", domain.OrgRoleMember, time.Now()))
	organizations := access.Organizations{Store: f.q}
	canManage := func(userID, orgID string) error {
		return organizations.CanManage(ctx, access.Actor{Kind: access.KindUser, ID: userID}, orgID, domain.PermissionAPIKeysManage)
	}

	require.NoError(t, canManage("user-admin", "org-managed"))
	require.ErrorIs(t, canManage("user-plain", "org-managed"), access.ErrForbidden)
	require.ErrorIs(t, canManage("user-admin", "org-neighbor"), access.ErrForbidden)
	require.ErrorIs(t, canManage("user-admin", "org-unknown"), access.ErrForbidden)

	require.NoError(t, f.q.RemoveOrgMember(ctx, org, "user-admin", time.Now()))
	require.ErrorIs(t, canManage("user-admin", "org-managed"), access.ErrForbidden)
}
