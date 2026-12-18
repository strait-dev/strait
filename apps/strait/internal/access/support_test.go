package access_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

func TestSupportAuthenticator(t *testing.T) {
	t.Parallel()
	key := domain.SupportKeyTag + strings.Repeat("ab", 32)
	grant := &domain.SupportGrant{ID: "grant-1", ProjectID: "p", EnvironmentID: "e", KeyHash: crypto.HashToken(crypto.TokenKindSupportKey, key)}
	lookup := func(_ context.Context, hash string) (*domain.SupportGrant, error) {
		if hash != grant.KeyHash {
			return nil, store.ErrSupportGrantNotFound
		}
		return grant, nil
	}

	t.Run("DBG-036 the caller of a support key has no permission in its own project", func(t *testing.T) {
		t.Parallel()
		lockout := &openLockout{}
		actor, found, err := access.SupportAuthenticator{Lookup: lookup, Lockout: lockout}.Authenticate(t.Context(), "ip", "Bearer "+key)
		require.NoError(t, err)
		assert.Same(t, grant, found)
		assert.Equal(t, access.KindSupport, actor.Kind)
		assert.Zero(t, lockout.failures)
		for _, scope := range append(slices.Collect(maps.Keys(domain.ValidScopes)), domain.ScopeAll) {
			err := access.Authorize(t.Context(), nil, actor, access.Request{Permission: scope, ProjectID: "p"})
			require.ErrorIs(t, err, access.ErrForbidden, scope)
		}
	})

	t.Run("DBG-036 a key that opens nothing is refused alike and counts", func(t *testing.T) {
		t.Parallel()
		lockout, looked := &openLockout{}, 0
		auth := access.SupportAuthenticator{Lockout: lockout, Lookup: func(ctx context.Context, hash string) (*domain.SupportGrant, error) {
			looked++
			return lookup(ctx, hash)
		}}
		reasons := map[string]bool{}
		refused := []string{"", "Bearer ", "Bearer " + domain.SupportKeyTag, "Bearer " + key + "00", "Bearer " + key[:len(key)-2], "Bearer " + domain.SupportKeyTag + strings.Repeat("cd", 32)}
		for _, header := range refused {
			_, _, err := auth.Authenticate(t.Context(), "ip", header)
			require.ErrorIs(t, err, access.ErrUnauthenticated, header)
			reasons[access.Reason(err, "")] = true
		}
		assert.Len(t, reasons, 1)
		assert.Equal(t, len(refused), lockout.failures)
		assert.Equal(t, 1, looked, "only a whole key is looked up")
	})

	t.Run("DBG-036 a database that is down opens nothing and locks nobody out", func(t *testing.T) {
		t.Parallel()
		lockout := &openLockout{}
		_, _, err := access.SupportAuthenticator{Lockout: lockout, Lookup: func(context.Context, string) (*domain.SupportGrant, error) {
			return nil, errors.New("down")
		}}.Authenticate(t.Context(), "ip", "Bearer "+key)
		require.ErrorIs(t, err, access.ErrUnavailable)
		assert.Zero(t, lockout.failures)
	})

	t.Run("DBG-036 a locked out address is refused before the lookup", func(t *testing.T) {
		t.Parallel()
		_, _, err := access.SupportAuthenticator{Lockout: &shutLockout{}, Lookup: lookup}.Authenticate(t.Context(), "ip", "Bearer "+key)
		require.ErrorIs(t, err, access.ErrLockedOut)
	})
}

// rolePermissions gives every person one role.
type rolePermissions []string

func (p rolePermissions) RolePermissions(context.Context, string, string) ([]string, error) {
	return p, nil
}

func (rolePermissions) PolicyAllows(context.Context, string, string, string, access.Resource) bool {
	return false
}

func TestCanGrantSupport(t *testing.T) {
	t.Parallel()
	person := access.Actor{Kind: access.KindUser, ID: "u", ProjectID: "p"}
	admin := rolePermissions{domain.ScopeAll}
	require.NoError(t, access.CanGrantSupport(t.Context(), admin, person, "p"), "DBG-036 an admin of the project")

	narrow := person
	narrow.Ceiling = []string{domain.ScopeRunsRead}
	for name, tc := range map[string]struct {
		actor access.Actor
		perms rolePermissions
	}{
		"no admin":            {person, rolePermissions{domain.ScopeAPIKeysManage, domain.ScopeRBACManage}},
		"a token cut down":    {narrow, admin},
		"an API key":          {access.Actor{Kind: access.KindAPIKey, ID: "k", ProjectID: "p", Scopes: []string{domain.ScopeAll}}, admin},
		"a machine":           {access.Actor{Kind: access.KindMachine, ID: "m", ProjectID: "p", Scopes: []string{domain.ScopeAll}}, admin},
		"the internal secret": {access.Actor{Kind: access.KindInternal, ID: "u", ProjectID: "p"}, admin},
		"a support key":       {access.Actor{Kind: access.KindSupport, ID: "s", ProjectID: "p", Scopes: []string{}}, admin},
	} {
		t.Run("DBG-036 "+name+" makes no grant", func(t *testing.T) {
			t.Parallel()
			require.ErrorIs(t, access.CanGrantSupport(t.Context(), tc.perms, tc.actor, "p"), access.ErrForbidden)
		})
	}
}
