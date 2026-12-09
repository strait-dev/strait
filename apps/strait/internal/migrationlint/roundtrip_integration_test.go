//go:build integration

package migrationlint_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// migrationsRelPath is the path to the migrations directory relative to this file.
const migrationsRelPath = "../../migrations"

// TestMigrationRoundtrip_EveryMigration_DB070 applies each migration on its own: up, then its down,
// then up again. After the down the schema equals the one before the migration, and after the
// second up it equals the first up. It discovers the migrations from the embedded history, so a
// new migration is covered the day it is added, with no test to write.
func TestMigrationRoundtrip_EveryMigration_DB070(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	tdb, err := testutil.SetupSharedTestDB(ctx, migrationsRelPath, "migrationlint-roundtrip-every")
	require.NoError(t, err)
	defer tdb.Cleanup(ctx)

	files, err := store.MigrationFiles(nil)
	require.NoError(t, err)
	require.NotEmpty(t, files)

	m := newFileMigrator(t, tdb.ConnStr)
	require.NoError(t, m.Down())

	for _, f := range files {
		passed := t.Run("TOOL-016 migration "+f.Name+" round trips", func(t *testing.T) {
			before := schemaShape(ctx, t, tdb.Pool)

			require.NoError(t, m.Steps(1))
			afterUp := schemaShape(ctx, t, tdb.Pool)

			require.NoError(t, m.Steps(-1))
			assert.Empty(t, shapeDiff(before, schemaShape(ctx, t, tdb.Pool)),
				"the schema after the down file must equal the schema before the migration")

			require.NoError(t, m.Steps(1))
			assert.Empty(t, shapeDiff(afterUp, schemaShape(ctx, t, tdb.Pool)), "the second up must reproduce the first")
		})
		require.True(t, passed, "later migrations build on %s", f.Name)
	}
}
