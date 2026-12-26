//go:build integration

package migrationlint_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// The version before the migration that normalizes stored level filters.
const beforeLogDrainLevelNames = 28

// TestMigrationLogDrainLevelNames checks what the level name migration does to
// filters written before the API checked them. Known spellings take the name the
// API accepts. A name Strait does not know stays as it is: dropping it could
// leave an empty filter, which would send the drain every level.
func TestMigrationLogDrainLevelNames(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	tdb, err := testutil.SetupSharedTestDB(ctx, migrationsRelPath, "migrationlint-log-drain-levels")
	require.NoError(t, err)
	defer tdb.Cleanup(ctx)

	m := newFileMigrator(t, tdb.ConnStr)
	require.NoError(t, m.Down())
	require.NoError(t, m.Migrate(beforeLogDrainLevelNames))

	cases := []struct {
		name          string
		before, after []string
	}{
		{name: "an alias", before: []string{"warning", "error"}, after: []string{"warn", "error"}},
		{name: "every alias and case", before: []string{"WARNING", "Err", "information", "informational", "DEBUG"}, after: []string{"warn", "error", "info", "debug"}},
		{name: "an alias beside its name", before: []string{"warn", "Warning"}, after: []string{"warn"}},
		{name: "an unknown name beside a known one", before: []string{"Fatal", "ERROR"}, after: []string{"Fatal", "error"}},
		{name: "only unknown names", before: []string{"verbose"}, after: []string{"verbose"}},
		{name: "already valid", before: []string{"error"}, after: []string{"error"}},
		{name: "no filter", before: []string{}, after: []string{}},
	}
	ids := make([]string, len(cases))
	for i, c := range cases {
		ids[i] = uuid.NewString()
		_, err := tdb.Pool.Exec(ctx, `
			INSERT INTO log_drains (id, project_id, name, endpoint_url, level_filter)
			VALUES ($1, $2, $3, 'https://example.com/logs', $4)`,
			ids[i], uuid.NewString(), c.name, c.before)
		require.NoError(t, err)
	}

	require.NoError(t, m.Steps(1))

	for i, c := range cases {
		t.Run("EVT-188 migration keeps "+c.name+" safe", func(t *testing.T) {
			var got []string
			require.NoError(t, tdb.Pool.QueryRow(ctx,
				`SELECT level_filter FROM log_drains WHERE id = $1`, ids[i]).Scan(&got))
			assert.Equal(t, c.after, got)
		})
	}
}
