//go:build integration

package migrationlint_test

import (
	"context"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// Migration up/down drill.
//
// Runs all migrations up, then all down to zero, then all up again.
// Verifies every .down.sql actually reverses its .up.sql without error.
// This catches migrations that add columns in the up but forget to
// drop them in the down.

// schemaShape returns every object the migrations make in the public and pgque schemas (minus
// the migration bookkeeping table) as sorted lines, so two states compare with one assertion.
// Objects that belong to an extension are represented by the extension itself.
func schemaShape(ctx context.Context, t *testing.T, pool *pgxpool.Pool) []string {
	t.Helper()
	rows, err := pool.Query(ctx, `
		WITH rels AS (
			SELECT c.oid, n.nspname || '.' || c.relname AS name, c.relkind, c.relpersistence,
			       c.reloptions, c.relrowsecurity, c.relforcerowsecurity, c.relacl
			  FROM pg_class c
			  JOIN pg_namespace n ON n.oid = c.relnamespace
			 WHERE n.nspname IN ('public', 'pgque')
			   AND c.relname NOT LIKE 'schema\_migrations%'
		)
		SELECT 'relation ' || name || ' ' || relkind::text || relpersistence::text || ' ' || COALESCE(reloptions::text, '') ||
		       ' rls=' || relrowsecurity || ' force=' || relforcerowsecurity || ' acl=' || COALESCE(relacl::text, '')
		  FROM rels
		UNION ALL
		SELECT 'column ' || r.name || '.' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod) || ' notnull=' || a.attnotnull ||
		       ' default=' || COALESCE(pg_get_expr(d.adbin, d.adrelid), '') || ' acl=' || COALESCE(a.attacl::text, '')
		  FROM rels r
		  JOIN pg_attribute a ON a.attrelid = r.oid AND a.attnum > 0 AND NOT a.attisdropped
		  LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
		 WHERE r.relkind IN ('r', 'p', 'v')
		UNION ALL
		SELECT 'index ' || r.name || ' ' || pg_get_indexdef(r.oid) FROM rels r WHERE r.relkind IN ('i', 'I')
		UNION ALL
		SELECT 'partition ' || r.name || ' of ' || i.inhparent::regclass::text FROM rels r JOIN pg_inherits i ON i.inhrelid = r.oid
		UNION ALL
		SELECT 'view ' || r.name || ' ' || pg_get_viewdef(r.oid) FROM rels r WHERE r.relkind = 'v'
		UNION ALL
		SELECT 'constraint ' || r.name || '.' || c.conname || ' ' || pg_get_constraintdef(c.oid)
		  FROM rels r JOIN pg_constraint c ON c.conrelid = r.oid
		UNION ALL
		SELECT 'trigger ' || r.name || '.' || g.tgname || ' ' || pg_get_triggerdef(g.oid)
		  FROM rels r JOIN pg_trigger g ON g.tgrelid = r.oid AND NOT g.tgisinternal
		UNION ALL
		SELECT 'policy ' || schemaname || '.' || tablename || '.' || policyname || ' ' || cmd || ' ' ||
		       COALESCE(qual, '') || ' check=' || COALESCE(with_check, '')
		  FROM pg_policies
		UNION ALL
		SELECT 'function ' || pg_get_functiondef(p.oid)
		  FROM pg_proc p
		  JOIN pg_namespace n ON n.oid = p.pronamespace
		 WHERE n.nspname IN ('public', 'pgque')
		   AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.objid = p.oid AND d.deptype = 'e')
		UNION ALL
		SELECT 'schema ' || nspname FROM pg_namespace WHERE nspname = 'pgque'
		UNION ALL
		SELECT 'extension ' || extname FROM pg_extension`)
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

func newFileMigrator(t *testing.T, connStr string) *migrate.Migrate {
	t.Helper()
	m, err := migrate.New("file://"+filepath.Join("..", "..", "migrations"), connStr)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = m.Close() })
	return m
}

func TestMigrationDrill_UpDownUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	tdb, err := testutil.SetupSharedTestDB(ctx, migrationsRelPath, "migrationlint-drill")
	require.NoError(t, err)
	defer tdb.Cleanup(ctx)

	m := newFileMigrator(t, tdb.ConnStr)
	_, dirty, err := m.Version()
	require.NoError(t, err)
	require.False(t, dirty, "the template database must start clean")
	// The test harness grants its application role extra privileges after migrating, so the
	// reference schema is rebuilt from the migrations alone.
	require.NoError(t, m.Down())
	require.NoError(t, m.Up())
	atHead := schemaShape(ctx, t, tdb.Pool)
	require.NotEmpty(t, atHead)

	t.Run("TOOL-015 every down file runs and leaves nothing behind", func(t *testing.T) {
		require.NoError(t, m.Down())

		_, _, err := m.Version()
		require.ErrorIs(t, err, migrate.ErrNilVersion)
		assert.Equal(t, []string{"extension plpgsql"}, schemaShape(ctx, t, tdb.Pool))
	})

	t.Run("TOOL-015 a second up reproduces the schema at head", func(t *testing.T) {
		require.NoError(t, m.Up())

		assert.Empty(t, shapeDiff(atHead, schemaShape(ctx, t, tdb.Pool)), "a second up must reproduce the first schema")
	})
}
