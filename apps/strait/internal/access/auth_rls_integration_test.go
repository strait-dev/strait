//go:build integration

package access_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func appRoleQueries(t *testing.T, db *testutil.TestDB) *store.Queries {
	t.Helper()
	cfg := db.Pool.Config()
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE strait_app")
		return err
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return store.NewWithContextRouting(store.NewScopedPool(pool, pool, false))
}

// TestSessionAndMachineAuthWorkUnderForcedRLS pins that authentication scopes
// its role, mapping and membership lookups to the project before the final
// request scope exists. Without the scope, forced RLS hides those rows and every
// session or OIDC login is refused.
func TestSessionAndMachineAuthWorkUnderForcedRLS(t *testing.T) {
	f := newAccessFixture(t)
	appQ := appRoleQueries(t, f.db)
	ctx := context.Background()

	project, scope := f.project(t, "org-auth-rls")
	const userID = "user-auth-rls"
	f.member(t, "org-auth-rls", userID)
	viewer := f.roleID(t, project.ID, "viewer")
	require.NoError(t, f.q.AssignMemberRole(ctx, &domain.ProjectMemberRole{
		ProjectID: project.ID, UserID: userID, RoleID: viewer,
	}))

	t.Run("session admission finds the project role", func(t *testing.T) {
		issuer := newTestIssuer(t)
		token := issuer.sign(t, "key-1", sessionClaims(userID, "session-rls", time.Now()))
		authenticator := access.SessionAuthenticator{Verifier: issuer.verifier(), Store: appQ, Lockout: &openLockout{}}

		actor, _, err := authenticator.Authenticate(ctx, "10.0.0.1", token, project.ID)
		require.NoError(t, err)
		assert.Equal(t, viewer, actor.RoleID)
	})

	t.Run("machine authentication finds the project mapping", func(t *testing.T) {
		require.NoError(t, f.q.CreateOIDCClaimMapping(ctx, scope, &domain.OIDCClaimMapping{
			ClaimName: "azp", ClaimValue: "deploy-bot", RoleID: viewer,
		}))

		actor, err := access.AuthenticateMachine(ctx, appQ, access.MachineToken{
			Subject: "client-rls", Claims: map[string]any{"azp": "deploy-bot"},
		}, project.ID)
		require.NoError(t, err)
		assert.NotEmpty(t, actor.Scopes)
	})
}
