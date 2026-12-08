//go:build integration

package access_test

import (
	"testing"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The queries access decides from return a typed error with no project, and
// nothing of another project's with one.
func TestScopedAccessQueries(t *testing.T) {
	f := newAccessFixture(t)
	ctx := t.Context()
	project, scope := f.project(t, "org-tenant-a")
	_, foreign := f.project(t, "org-tenant-b")
	key := f.apiKey(t, project.ID)
	roleID := f.roleID(t, project.ID, "viewer")
	mapping := &domain.OIDCClaimMapping{ClaimName: "azp", ClaimValue: "bot", RoleID: roleID}
	require.NoError(t, f.q.CreateOIDCClaimMapping(ctx, scope, mapping))
	f.member(t, "org-tenant-a", "user-a")

	t.Run("ACC-136 a query with no project is refused", func(t *testing.T) {
		var none store.ProjectScope

		_, err := f.q.GetAPIKeyByID(ctx, none, key.ID)
		require.ErrorIs(t, err, store.ErrMissingScope)
		require.ErrorIs(t, f.q.RevokeAPIKey(ctx, none, key.ID), store.ErrMissingScope)
		_, err = f.q.GetProjectRole(ctx, none, roleID)
		require.ErrorIs(t, err, store.ErrMissingScope)
		require.ErrorIs(t, f.q.DeleteProjectRole(ctx, none, roleID), store.ErrMissingScope)
		_, err = f.q.ListOIDCClaimMappings(ctx, none)
		require.ErrorIs(t, err, store.ErrMissingScope)
		_, err = f.q.GetOrgMembership(ctx, none, "user-a")
		require.ErrorIs(t, err, store.ErrMissingScope)
	})

	t.Run("ACC-136 another project's rows are not found", func(t *testing.T) {
		_, err := f.q.GetAPIKeyByID(ctx, foreign, key.ID)
		require.ErrorIs(t, err, store.ErrAPIKeyNotFound)
		require.ErrorIs(t, f.q.RevokeAPIKey(ctx, foreign, key.ID), store.ErrAPIKeyNotFound)
		_, err = f.q.GetProjectRole(ctx, foreign, roleID)
		require.ErrorIs(t, err, store.ErrRoleNotFound)
		mappings, err := f.q.ListOIDCClaimMappings(ctx, foreign)
		require.NoError(t, err)
		assert.Empty(t, mappings)
		require.ErrorIs(t, f.q.DeleteOIDCClaimMapping(ctx, foreign, mapping.ID), store.ErrOIDCMappingNotFound)
		membership, err := f.q.GetOrgMembership(ctx, foreign, "user-a")
		require.NoError(t, err)
		assert.Empty(t, membership.Role, "membership of one organization says nothing about another")
	})

	t.Run("ACC-136 a role of another project cannot be assigned", func(t *testing.T) {
		f.member(t, "org-tenant-b", "user-b")

		err := access.Roles{Store: f.q}.Assign(ctx, &domain.ProjectMemberRole{
			ProjectID: foreign.ProjectID(), UserID: "user-b", RoleID: roleID,
		})

		require.ErrorIs(t, err, store.ErrRoleNotFound)
		held, err := f.q.GetUserPermissionsScoped(ctx, testutil.AccessProjectScope(foreign.ProjectID()), "user-b")
		require.NoError(t, err)
		assert.Empty(t, held)
	})
}
