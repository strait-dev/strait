//go:build integration

package store_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestGatewayLimitSettings(t *testing.T) {
	ctx := t.Context()
	mustClean(t, ctx)
	q := appRoleStore(t)
	full, partial, bare := testutil.ID("limits-full"), testutil.ID("limits-partial"), testutil.ID("limits-bare")
	for _, id := range []string{full, partial, bare} {
		require.NoError(t, superuserStore(t).CreateProject(ctx, &domain.Project{ID: id, OrgID: "org-1", Name: id}))
	}
	set := func(projectID, columns, values string) error {
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO project_settings (project_id, `+columns+`) VALUES ($1, `+values+`)
			ON CONFLICT (project_id) DO UPDATE SET (project_id, `+columns+`) = (EXCLUDED.project_id, `+values+`)`, projectID)
		return err
	}
	require.NoError(t, set(full, "max_workers, max_workers_per_key, worker_messages_per_second, serve_callbacks_per_second", "5, 4, 3, 2"))
	require.NoError(t, set(partial, "worker_messages_per_second", "50"))
	want := map[string]domain.GatewayLimitSettings{
		full:    {MaxWorkers: 5, MaxWorkersPerKey: 4, WorkerMessagesPerSecond: 3, ServeCallbacksPerSecond: 2},
		partial: {WorkerMessagesPerSecond: 50},
	}

	t.Run("SDK-084 a project reads its own limits and zero for what it did not set", func(t *testing.T) {
		for _, id := range []string{full, partial, bare} {
			scope, err := store.NewProjectScope(id)
			require.NoError(t, err)
			got, err := q.GetGatewayLimits(store.ProjectScopedContext(ctx, id), scope)
			require.NoError(t, err)
			assert.Equal(t, want[id], got)
		}
	})

	t.Run("SDK-084 row level security hides the limits of another project", func(t *testing.T) {
		scope, err := store.NewProjectScope(full)
		require.NoError(t, err)
		got, err := q.GetGatewayLimits(store.ProjectScopedContext(ctx, bare), scope)
		require.NoError(t, err)
		assert.Zero(t, got)
	})

	t.Run("SDK-084 the gateway reads the limits of every project it serves at once", func(t *testing.T) {
		got, err := q.ListGatewayLimits(store.PlatformContext(ctx, store.PlatformScheduler), store.NewSystemScope("gateway_limits"), []string{full, partial, bare})
		require.NoError(t, err)
		assert.Equal(t, want, withoutUnset(got))
	})

	t.Run("SDK-084 zero is refused, so no setting can mean unlimited", func(t *testing.T) {
		for _, column := range []string{"max_workers", "max_workers_per_key", "worker_messages_per_second", "serve_callbacks_per_second"} {
			var refused *pgconn.PgError
			require.ErrorAs(t, set(bare, column, "0"), &refused, column)
			assert.Equal(t, "project_settings_gateway_limits_check", refused.ConstraintName)
		}
	})
}

// withoutUnset drops the projects whose settings row names no gateway limit.
func withoutUnset(limits map[string]domain.GatewayLimitSettings) map[string]domain.GatewayLimitSettings {
	for id, settings := range limits {
		if settings == (domain.GatewayLimitSettings{}) {
			delete(limits, id)
		}
	}
	return limits
}
