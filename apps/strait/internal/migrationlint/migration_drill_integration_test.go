//go:build integration

package migrationlint_test

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/migrationlint"
	"strait/internal/testutil"
)

// Migration up/down drill.
//
// Runs all migrations up, then all down to zero, then all up again.
// Verifies every .down.sql actually reverses its .up.sql without error.
// This catches migrations that add columns in the up but forget to
// drop them in the down.

// schemaShape returns every column, index, constraint, trigger and view in the public schema (minus the migration
// bookkeeping table) as sorted lines, so two states compare with one assertion.
func schemaShape(ctx context.Context, t *testing.T, pool *pgxpool.Pool) []string {
	t.Helper()
	rows, err := pool.Query(ctx, `
		SELECT 'column ' || table_name || '.' || column_name || ' ' || data_type || ' ' || is_nullable || ' ' || COALESCE(column_default, '')
		  FROM information_schema.columns
		 WHERE table_schema = 'public' AND table_name <> 'schema_migrations'
		UNION ALL
		SELECT 'index ' || tablename || '.' || indexname || ' ' || indexdef
		  FROM pg_indexes
		 WHERE schemaname = 'public' AND tablename <> 'schema_migrations'
		UNION ALL
		SELECT 'constraint ' || conrelid::regclass::text || '.' || conname || ' ' || pg_get_constraintdef(oid)
		  FROM pg_constraint
		 WHERE connamespace = 'public'::regnamespace AND conrelid <> 0 AND contype <> 'n' AND conrelid::regclass::text <> 'schema_migrations'
		UNION ALL
		SELECT 'trigger ' || tgrelid::regclass::text || '.' || tgname || ' ' || pg_get_triggerdef(oid)
		  FROM pg_trigger
		 WHERE NOT tgisinternal AND tgrelid::regclass::text <> 'schema_migrations'
		UNION ALL
		SELECT 'view ' || viewname || ' ' || definition
		  FROM pg_views
		 WHERE schemaname = 'public'`)
	require.NoError(t, err)
	defer rows.Close()

	var shape []string
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		shape = append(shape, line)
	}
	require.NoError(t, rows.Err())
	sort.Strings(shape)
	return shape
}

// TestMigrationDrill_UpDownUp rolls every migration after the baseline cutoff back and forward on a
// real database. Migrations at or below the cutoff are history: their down files predate the drill
// and several no longer apply cleanly (for example a down that recreates an index on a table later
// migrations changed), so the drill starts at the cutoff and proves the chain the team still ships.
// knownDownDrift lists the differences a roll back to the cutoff leaves that history cannot fix
// (merged migrations are never edited). Each entry names the migration whose down file causes it.
// A new migration must reverse its up file exactly, so nothing is added here for new work.
var knownDownDrift = slices.Concat(knownDownDriftByVersion[340])

// knownDownDriftByVersion is the same list keyed by the migration that causes each difference.
var knownDownDriftByVersion = map[uint][]string{
	// 000340 down restores the column without the DEFAULT 0 its up file dropped.
	340: {
		"missing: column enterprise_contracts.included_credit_microusd bigint NO ",
		"extra:   column enterprise_contracts.included_credit_microusd bigint NO 0",
	},
}

// shapeDiff lists the lines only in want (prefixed "missing") and only in got ("extra"), so a
// failed comparison prints the difference instead of both schemas.
func shapeDiff(want, got []string) []string {
	wantSet := make(map[string]bool, len(want))
	for _, l := range want {
		wantSet[l] = true
	}
	gotSet := make(map[string]bool, len(got))
	for _, l := range got {
		gotSet[l] = true
	}
	var diff []string
	for _, l := range want {
		if !gotSet[l] {
			diff = append(diff, "missing: "+l)
		}
	}
	for _, l := range got {
		if !wantSet[l] {
			diff = append(diff, "extra:   "+l)
		}
	}
	return diff
}

func TestMigrationDrill_UpDownUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	tdb, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "migrationlint-drill")
	require.NoError(t, err)
	defer tdb.Cleanup(ctx)

	sourceURL := "file://" + filepath.Join("..", "..", "migrations")
	newMigrate := func(t *testing.T) *migrate.Migrate {
		t.Helper()
		m, err := migrate.New(sourceURL, tdb.ConnStr)
		require.NoError(t, err)
		t.Cleanup(func() { _, _ = m.Close() })
		return m
	}
	migrateTo := func(t *testing.T, version uint) {
		t.Helper()
		if err := newMigrate(t).Migrate(version); err != nil && !errors.Is(err, migrate.ErrNoChange) {
			require.NoErrorf(t, err, "migrate to version %d", version)
		}
	}

	head, dirty, err := newMigrate(t).Version()
	require.NoError(t, err)
	require.False(t, dirty, "the template database must start clean")
	require.Greater(t, head, uint(migrationlint.BaselineCutoff), "there must be migrations above the cutoff to drill")
	atHead := schemaShape(ctx, t, tdb.Pool)
	require.NotEmpty(t, atHead)

	t.Run("TOOL-015 every down file above the cutoff runs and the schema equals a fresh one at the cutoff", func(t *testing.T) {
		migrateTo(t, migrationlint.BaselineCutoff)
		rolledBack := schemaShape(ctx, t, tdb.Pool)

		// A database built only up to the cutoff, with none of the later migrations ever applied.
		_, err := tdb.Pool.Exec(ctx, `DROP SCHEMA public CASCADE; CREATE SCHEMA public;`)
		require.NoError(t, err)
		migrateTo(t, migrationlint.BaselineCutoff)
		fresh := schemaShape(ctx, t, tdb.Pool)

		var unexplained []string
		for _, d := range shapeDiff(fresh, rolledBack) {
			if !slices.Contains(knownDownDrift, d) {
				unexplained = append(unexplained, d)
			}
		}
		assert.Empty(t, unexplained, "rolling back to the cutoff must leave the schema a fresh build to the cutoff has")
	})

	t.Run("TOOL-015 a second up from the cutoff reproduces the schema at head", func(t *testing.T) {
		migrateTo(t, head)

		assert.Empty(t, shapeDiff(atHead, schemaShape(ctx, t, tdb.Pool)), "a second up must reproduce the first schema")
	})
}
