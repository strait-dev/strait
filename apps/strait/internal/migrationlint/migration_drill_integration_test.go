//go:build integration

package migrationlint_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// Migration up/down drill.
//
// Applies every migration, rolls back every migration after the PgQue install,
// and applies them again. Each down file in that range must reverse its up
// file, and the schema after the second up must equal the schema before the
// rollback, which catches a down that leaves an object behind or drops one it
// did not create. Migrations before the PgQue install are frozen history whose
// down files are not exercised.

// drillFloorVersion is the version of the vendored PgQue install. The drill rolls
// back to it, so it covers every migration added after that install.
const drillFloorVersion = 306

func TestMigrationDrill_UpDownUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	tdb, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "migrationlint-drill")
	require.NoError(t, err)
	defer tdb.Cleanup(ctx)

	migrationsPath := filepath.Join("..", "..", "migrations")
	sourceURL := "file://" + migrationsPath

	// Run all migrations up (already done by SetupTestDB, but let's confirm).
	m, err := migrate.New(sourceURL, tdb.ConnStr)
	require.NoError(t, err)
	defer func() { _, _ = m.Close() }()

	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		require.NoError(t, err)
	}
	latest, dirty, err := m.Version()
	require.NoError(t, err)
	require.False(t, dirty)
	require.Greater(t, latest, uint(drillFloorVersion), "the drill needs migrations after the PgQue install")
	before := drillSchemaSignature(ctx, t, tdb)

	// Roll back to the PgQue install.
	require.NoError(t, m.Migrate(drillFloorVersion), "rolling back to the PgQue install")
	rolledBack, dirty, err := m.Version()
	require.NoError(t, err)
	require.False(t, dirty)
	require.Equal(t, uint(drillFloorVersion), rolledBack)
	require.NotEqual(t, before, drillSchemaSignature(ctx, t, tdb), "the rollback changed the schema")

	// Re-apply everything and compare with the schema before the rollback.
	require.NoError(t, m.Up(), "re-applying after the rollback")
	reapplied, dirty, err := m.Version()
	require.NoError(t, err)
	require.False(t, dirty)
	require.Equal(t, latest, reapplied)
	require.Equal(t, before, drillSchemaSignature(ctx, t, tdb), "up, down, up must end in the schema it started from")
}

// drillSchemaSignature describes every column and index in the public and pgque
// schemas, so two states compare equal only when the schema is the same.
func drillSchemaSignature(ctx context.Context, t *testing.T, tdb *testutil.TestDB) string {
	t.Helper()
	rows, err := tdb.Pool.Query(ctx, `
		SELECT line FROM (
			SELECT 'column ' || table_schema || '.' || table_name || '.' || column_name || ':' || data_type || ':' || is_nullable AS line
			FROM information_schema.columns WHERE table_schema IN ('public', 'pgque')
			UNION ALL
			SELECT 'index ' || schemaname || '.' || tablename || '.' || indexname FROM pg_indexes WHERE schemaname IN ('public', 'pgque')
			UNION ALL
			SELECT 'view ' || table_schema || '.' || table_name FROM information_schema.views WHERE table_schema IN ('public', 'pgque')
		) s ORDER BY line`)
	require.NoError(t, err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		out = append(out, line)
	}
	require.NoError(t, rows.Err())
	return strings.Join(out, "\n")
}
