//go:build integration

package access_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
)

// stepClock is a clock a test moves by hand.
type stepClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *stepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *stepClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestIssuerKeyRotation(t *testing.T) {
	ctx := context.Background()

	t.Run("ACC-083 a new key is accepted after a refresh and the removed one is refused", func(t *testing.T) {
		issuer := newTestIssuer(t)
		clock := &stepClock{now: time.Now()}
		keys := issuer.keySet(clock.Now)
		_, err := keys.Key(ctx, "key-1")
		require.NoError(t, err)

		issuer.publish(t, "key-2")
		clock.advance(10 * time.Second)
		_, err = keys.Key(ctx, "key-2")

		require.NoError(t, err)
		_, err = keys.Key(ctx, "key-1")
		assert.ErrorIs(t, err, access.ErrTokenInvalid)
	})

	t.Run("ACC-083 a removed key stops within the cache age with no unknown key in sight", func(t *testing.T) {
		issuer := newTestIssuer(t)
		clock := &stepClock{now: time.Now()}
		keys := issuer.keySet(clock.Now)
		_, err := keys.Key(ctx, "key-1")
		require.NoError(t, err)

		issuer.publish(t, "key-2")
		clock.advance(5 * time.Minute)
		_, err = keys.Key(ctx, "key-1")

		assert.ErrorIs(t, err, access.ErrTokenInvalid)
	})

	t.Run("ACC-083 an unreachable issuer keeps its last keys for an hour and no longer", func(t *testing.T) {
		issuer := newTestIssuer(t)
		clock := &stepClock{now: time.Now()}
		keys := issuer.keySet(clock.Now)
		_, err := keys.Key(ctx, "key-1")
		require.NoError(t, err)
		issuer.setDown(true)

		clock.advance(30 * time.Minute)
		_, err = keys.Key(ctx, "key-1")
		require.NoError(t, err)

		clock.advance(31 * time.Minute)
		_, err = keys.Key(ctx, "key-1")
		assert.ErrorIs(t, err, access.ErrUnavailable)
	})
}

func TestStoredClaimMappings(t *testing.T) {
	f := newAccessFixture(t)
	ctx := t.Context()
	project, scope := f.project(t, "org-machines")
	other, otherScope := f.project(t, "org-machines")
	viewer := f.roleID(t, project.ID, "viewer")
	child := &domain.ProjectRole{ProjectID: project.ID, Name: "deployer", Permissions: []string{domain.PermissionJobsWrite}, ParentRoleID: viewer}
	require.NoError(t, f.q.CreateProjectRole(ctx, child))

	mapping := &domain.OIDCClaimMapping{ClaimName: "azp", ClaimValue: "deploy-bot", RoleID: child.ID}
	require.NoError(t, f.q.CreateOIDCClaimMapping(ctx, scope, mapping))
	token := access.MachineToken{Subject: "client-1", Claims: map[string]any{"azp": "deploy-bot"}}

	t.Run("ACC-082 a mapped token gets the role with what it inherits, in that project only", func(t *testing.T) {
		actor, err := access.AuthenticateMachine(ctx, f.q, token, project.ID)

		require.NoError(t, err)
		assert.Contains(t, actor.Scopes, domain.PermissionJobsWrite)
		assert.Contains(t, actor.Scopes, domain.PermissionJobsRead)
		_, err = access.AuthenticateMachine(ctx, f.q, token, other.ID)
		require.ErrorIs(t, err, access.ErrForbidden)
	})

	t.Run("a role of another project cannot be mapped", func(t *testing.T) {
		err := f.q.CreateOIDCClaimMapping(ctx, otherScope, &domain.OIDCClaimMapping{ClaimName: "azp", ClaimValue: "x", RoleID: child.ID})

		require.ErrorIs(t, err, store.ErrRoleNotFound)
	})

	t.Run("one claim value is mapped once", func(t *testing.T) {
		err := f.q.CreateOIDCClaimMapping(ctx, scope, &domain.OIDCClaimMapping{ClaimName: "azp", ClaimValue: "deploy-bot", RoleID: viewer})

		require.ErrorIs(t, err, store.ErrOIDCMappingExists)
	})

	t.Run("ACC-082 deleting the role ends the mapping", func(t *testing.T) {
		require.NoError(t, f.q.DeleteProjectRole(ctx, scope, child.ID))

		_, err := access.AuthenticateMachine(ctx, f.q, token, project.ID)

		require.ErrorIs(t, err, access.ErrForbidden)
	})
}

// Regression contract: removing a person must not turn their sign-in token into
// a machine's.
func TestClaimMappingsRefusePeople(t *testing.T) {
	f := newAccessFixture(t)
	ctx := t.Context()
	project, scope := f.project(t, "org-people")
	elsewhere, elsewhereScope := f.project(t, "org-elsewhere")
	for _, mapped := range []struct {
		project string
		scope   store.ProjectScope
	}{{project.ID, scope}, {elsewhere.ID, elsewhereScope}} {
		require.NoError(t, f.q.CreateOIDCClaimMapping(ctx, mapped.scope, &domain.OIDCClaimMapping{
			ClaimName: "hd", ClaimValue: "acme.test", RoleID: f.roleID(t, mapped.project, "viewer"),
		}))
	}
	org, err := f.q.ResolveOrgScope(ctx, "org-people")
	require.NoError(t, err)
	authenticate := func(subject, projectID string) error {
		_, err := access.AuthenticateMachine(ctx, f.q,
			access.MachineToken{Subject: subject, Claims: map[string]any{"hd": "acme.test"}}, projectID)
		return err
	}
	require.NoError(t, authenticate("user-ada", project.ID))

	t.Run("ACC-082 a member is refused, and stays refused once removed", func(t *testing.T) {
		require.NoError(t, f.q.AddOrgMember(ctx, org, "user-ada", domain.OrgRoleMember, time.Now()))
		require.ErrorIs(t, authenticate("user-ada", project.ID), access.ErrForbidden)

		require.NoError(t, f.q.RemoveOrgMember(ctx, org, "user-ada", time.Now()))
		require.NoError(t, f.q.RemoveOrgMember(ctx, org, "user-ada", time.Now()))

		require.ErrorIs(t, authenticate("user-ada", project.ID), access.ErrForbidden)
	})

	t.Run("ACC-082 a member dropped by a sync stays refused", func(t *testing.T) {
		owner := domain.OrgMember{UserID: "user-owner", Role: domain.OrgRoleOwner}
		_, err := f.q.SyncOrgMembers(ctx, org, []domain.OrgMember{owner, {UserID: "user-bo", Role: domain.OrgRoleMember}}, time.Now())
		require.NoError(t, err)
		removed, err := f.q.SyncOrgMembers(ctx, org, []domain.OrgMember{owner}, time.Now())
		require.NoError(t, err)
		require.Equal(t, []string{"user-bo"}, removed)

		require.ErrorIs(t, authenticate("user-bo", project.ID), access.ErrForbidden)
	})

	t.Run("a removal is remembered even for someone never synced", func(t *testing.T) {
		require.NoError(t, f.q.RemoveOrgMember(ctx, org, "user-early", time.Now()))

		require.ErrorIs(t, authenticate("user-early", project.ID), access.ErrForbidden)
	})

	t.Run("one organization's people say nothing about another's", func(t *testing.T) {
		require.NoError(t, authenticate("user-ada", elsewhere.ID))
		require.NoError(t, authenticate("user-owner", elsewhere.ID))
	})
}
