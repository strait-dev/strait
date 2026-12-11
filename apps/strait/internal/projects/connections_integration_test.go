//go:build integration

package projects_test

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
)

func TestConnections(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()
	project, scope := f.createProject(t, "org-connect", "Connect")
	environment, err := store.NewScope(project.ID, f.environmentID(t, project.ID, "production"))
	require.NoError(t, err)

	connect := func(t *testing.T, account, token string) *domain.Connection {
		t.Helper()
		connection := &domain.Connection{Provider: "github", ExternalAccountID: account, Scopes: []string{"repo"}}
		require.NoError(t, f.connections.Connect(ctx, environment, connection, crypto.NewSecret([]byte(token))))
		return connection
	}
	stored := func(t *testing.T, id string) int {
		t.Helper()
		return f.count(t, `SELECT COUNT(*) FROM connections WHERE id = $1`, id)
	}

	t.Run("PROJ-054 tokens are sealed and only Tokens returns them", func(t *testing.T) {
		connection := connect(t, "account-sealed", "token-canary")

		assert.Zero(t, f.count(t,
			`SELECT COUNT(*) FROM connections WHERE position('token-canary'::bytea IN tokens_sealed) > 0`))
		listed, err := f.connections.List(ctx, scope, 10, nil)
		require.NoError(t, err)
		require.NotEmpty(t, listed)
		encoded, err := json.Marshal(listed)
		require.NoError(t, err)
		assert.NotContains(t, string(encoded)+fmt.Sprintf("%+v", listed), "token-canary")
		for _, c := range listed {
			assert.Empty(t, c.Tokens.Reveal(), "a list reads no envelope")
		}
		tokens, err := f.connections.Tokens(ctx, scope, connection.ID)
		require.NoError(t, err)
		assert.Equal(t, "token-canary", string(tokens.Reveal()))
		assert.NotContains(t, f.payloads(t, project.ID), "token-canary")
	})

	t.Run("PROJ-054 a connection moves from active to expired to revoked", func(t *testing.T) {
		connection := connect(t, "account-states", "first")
		state := func(t *testing.T) domain.ConnectionState {
			t.Helper()
			current, err := f.connections.Get(ctx, scope, connection.ID)
			require.NoError(t, err)
			return current.State
		}
		assert.Equal(t, domain.ConnectionActive, state(t))

		err := f.connections.Connect(ctx, environment,
			&domain.Connection{Provider: "github", ExternalAccountID: "account-states"}, crypto.NewSecret([]byte("again")))
		require.ErrorIs(t, err, projects.ErrConnectionExists)

		require.NoError(t, f.connections.Expire(ctx, scope, connection.ID))
		assert.Equal(t, domain.ConnectionExpired, state(t))
		require.NoError(t, f.connections.Refresh(ctx, scope, connection.ID, crypto.NewSecret([]byte("second")), nil))
		assert.Equal(t, domain.ConnectionActive, state(t))

		require.NoError(t, f.connections.Revoke(ctx, scope, connection.ID))
		assert.Equal(t, domain.ConnectionRevoked, state(t))
		assert.Equal(t, 1, f.count(t,
			`SELECT COUNT(*) FROM connections WHERE id = $1 AND tokens_sealed IS NULL AND key_version IS NULL`, connection.ID))
		_, err = f.connections.Tokens(ctx, scope, connection.ID)
		require.ErrorIs(t, err, projects.ErrConnectionRevoked)
		require.ErrorIs(t, f.connections.Expire(ctx, scope, connection.ID), projects.ErrConnectionRevoked)

		again := connect(t, "account-states", "third")
		assert.Equal(t, connection.ID, again.ID)
		assert.Equal(t, domain.ConnectionActive, state(t))
	})

	t.Run("PROJ-054 a revoked connection is purged after its time to live", func(t *testing.T) {
		old := connect(t, "account-old", "a")
		recent := connect(t, "account-recent", "b")
		live := connect(t, "account-live", "c")
		require.NoError(t, f.connections.Revoke(ctx, scope, old.ID))
		require.NoError(t, f.connections.Revoke(ctx, scope, recent.ID))
		_, err := f.db.Pool.Exec(ctx, `UPDATE connections SET revoked_at = $2 WHERE id = $1`,
			old.ID, time.Now().Add(-projects.RevokedConnectionTTL-time.Hour))
		require.NoError(t, err)

		purged, err := f.connections.PurgeRevoked(ctx, time.Now())

		require.NoError(t, err)
		assert.EqualValues(t, 1, purged)
		assert.Zero(t, stored(t, old.ID))
		assert.Equal(t, 1, stored(t, recent.ID))
		assert.Equal(t, 1, stored(t, live.ID))
	})
}
