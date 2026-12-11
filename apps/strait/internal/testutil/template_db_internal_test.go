//go:build integration

package testutil

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/sourcegraph/conc/pool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// freshMigrations is a copy of the migrations with one more file, so that its
// template does not exist yet on a server other tests have used. It returns the
// folder and the template's name.
func freshMigrations(t *testing.T) (dir, template string) {
	t.Helper()
	dir = t.TempDir()
	require.NoError(t, os.CopyFS(dir, os.DirFS("../../migrations")))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "999999_probe.up.sql"), []byte("-- "+randomHex(8)+"\nSELECT 1;\n"), 0o600))
	hash, err := migrationHash(dir)
	require.NoError(t, err)
	return dir, "template_strait_" + hash[:16]
}

func sharedAdmin(ctx context.Context, t *testing.T) *pgx.Conn {
	t.Helper()
	shared, err := getSharedPostgres(ctx)
	require.NoError(t, err)
	admin, err := pgx.Connect(ctx, shared.ConnStr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	return admin
}

func TestTemplateDatabaseIsBuiltOnceAndSealed(t *testing.T) {
	ctx := t.Context()
	dir, template := freshMigrations(t)
	admin := sharedAdmin(ctx, t)

	const clones = 6
	setups := pool.NewWithResults[*TestDB]().WithContext(ctx)
	for range clones {
		setups.Go(func(ctx context.Context) (*TestDB, error) {
			return SetupSharedTestDB(ctx, dir, "template-probe")
		})
	}
	dbs, err := setups.Wait()
	for _, db := range dbs {
		t.Cleanup(func() { db.Cleanup(context.Background()) })
	}
	require.NoError(t, err)
	require.Len(t, dbs, clones)

	t.Run("TOOL-073 concurrent setups share one template and leave its lock free", func(t *testing.T) {
		var locks, templates int
		require.NoError(t, admin.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`).Scan(&locks))
		require.NoError(t, admin.QueryRow(ctx, `SELECT count(*) FROM pg_database WHERE datname = $1`, template).Scan(&templates))

		assert.Zero(t, locks, "advisory locks still held after setup returned")
		assert.Equal(t, 1, templates)
		for _, db := range dbs {
			var jobs int
			require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*) FROM jobs`).Scan(&jobs))
		}
	})

	t.Run("TOOL-073 the template refuses connections, so a clone never finds it in use", func(t *testing.T) {
		var isTemplate, allowsConnections bool
		require.NoError(t, admin.QueryRow(ctx, `SELECT datistemplate, datallowconn FROM pg_database WHERE datname = $1`, template).Scan(&isTemplate, &allowsConnections))

		assert.True(t, isTemplate)
		assert.False(t, allowsConnections)
	})
}

func TestTemplateDatabaseLeftHalfBuiltIsBuiltAgain(t *testing.T) {
	ctx := t.Context()
	dir, template := freshMigrations(t)
	admin := sharedAdmin(ctx, t)
	_, err := admin.Exec(ctx, "CREATE DATABASE "+quoteIdent(template))
	require.NoError(t, err)

	db, err := SetupSharedTestDB(ctx, dir, "half-built")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })

	t.Run("TOOL-073 a template with no seal is dropped and migrated", func(t *testing.T) {
		var jobs int
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*) FROM jobs`).Scan(&jobs))
	})
}
