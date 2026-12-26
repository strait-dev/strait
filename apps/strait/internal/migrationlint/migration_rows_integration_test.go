//go:build integration

package migrationlint_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// firstOfRelease is the first migration of the release that is not out yet. The drill over stored rows starts before it.
const firstOfRelease = "schedules_identity"

// longTables hold a row for each run, event or change of every project, so a migration that rewrites one stops the
// service for as long as it takes.
var longTables = []string{
	"runs", "run_attempts", "run_events", "run_waits", "workflow_run_steps", "workflow_run_waits", "events", "event_outbox",
	"record_entries", "pipeline_step_runs", "pipeline_undo_waits", "timers", "webhook_deliveries", "enqueue_outbox", "outbox", "usage_daily",
}

// TestMigrationsKeepStoredRows_DB070 applies the migrations of the release up, down and up again on a database in use:
// every table of a project has rows. No row is lost, and no long table is written anew.
func TestMigrationsKeepStoredRows_DB070(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	tdb, err := testutil.SetupSharedTestDB(ctx, migrationsRelPath, "migrationlint-rows")
	require.NoError(t, err)
	defer tdb.Cleanup(ctx)
	before := versionBefore(t, firstOfRelease)

	m := newFileMigrator(t, tdb.ConnStr)
	require.NoError(t, m.Down())
	require.NoError(t, m.Migrate(before))
	shapeBefore := schemaShape(ctx, t, tdb.Pool)
	seedRowsOfBefore(ctx, t, tdb.Pool)
	rowsBefore := rowCounts(ctx, t, tdb.Pool)
	filesBefore := tableFiles(ctx, t, tdb.Pool)
	for _, table := range longTables {
		if count, ok := rowsBefore[table]; ok && table != "outbox" {
			assert.NotZero(t, count, "%s needs a row for the drill", table)
		}
	}

	require.NoError(t, m.Up())
	shapeAfter := schemaShape(ctx, t, tdb.Pool)
	for table, count := range rowCounts(ctx, t, tdb.Pool) {
		old, existed := rowsBefore[table]
		switch {
		case !existed:
		case table == "schedules":
			assert.Equal(t, old+1, count, "a cron that was off gets a schedule")
		default:
			assert.Equal(t, old, count, "rows of %s after the first up", table)
		}
	}
	assert.Equal(t, filesBefore, tableFiles(ctx, t, tdb.Pool), "a long table keeps its file")

	require.NoError(t, m.Migrate(before))
	assert.Empty(t, shapeDiff(shapeBefore, schemaShape(ctx, t, tdb.Pool)), "the way back leaves the schema of before")
	assert.Equal(t, rowsBefore, rowCounts(ctx, t, tdb.Pool), "the way back keeps the rows of before")
	assert.Equal(t, filesBefore, tableFiles(ctx, t, tdb.Pool), "a long table keeps its file on the way back")

	require.NoError(t, m.Up())
	assert.Empty(t, shapeDiff(shapeAfter, schemaShape(ctx, t, tdb.Pool)), "the second up gives the schema of the first")
}

// versionBefore returns the version of the migration before the one with this name.
func versionBefore(t *testing.T, name string) uint {
	t.Helper()
	version, _ := testutil.MigrationNamed(t, name)
	files, err := store.MigrationFiles(nil)
	require.NoError(t, err)
	at := slices.IndexFunc(files, func(f store.MigrationFile) bool { return f.Version == version })
	require.Positive(t, at)
	return files[at-1].Version
}

// seedRowsOfBefore gives two projects a row in every table that the schema before the release has, and jobs and pipelines
// with a cron that is on and off.
func seedRowsOfBefore(ctx context.Context, t *testing.T, db *pgxpool.Pool) {
	t.Helper()
	for _, name := range []string{"migration-rows-a", "migration-rows-b"} {
		project := testutil.ID(name)
		for _, seed := range testutil.TenantSeeds {
			var exists bool
			require.NoError(t, db.QueryRow(ctx, `SELECT to_regclass('public.' || $1) IS NOT NULL`, seed.Table).Scan(&exists))
			// The insert of a schedule names columns that the schema before has not. A cron makes the row.
			if !exists || seed.Table == "schedules" {
				continue
			}
			_, err := db.Exec(ctx, seed.SQL(project))
			require.NoError(t, err, seed.Table)
		}
		_, err := db.Exec(ctx, `INSERT INTO events (project_id, source_id, dedupe_key)
			SELECT project_id, id, 'key' FROM event_sources WHERE project_id = $1`, project)
		require.NoError(t, err)
		_, err = db.Exec(ctx, `INSERT INTO run_events (run_id, type, message) SELECT id, 'log', 'line' FROM runs WHERE project_id = $1`, project)
		require.NoError(t, err)
		_, err = db.Exec(ctx, `WITH run AS (
				INSERT INTO runs (kind, definition_id, project_id, state, max_parallel_steps)
				SELECT 'pipeline', id, project_id, 'running', 0 FROM pipelines WHERE project_id = $1 RETURNING id)
			INSERT INTO pipeline_step_runs (id, pipeline_run_id, pipeline_step_id, step_ref, status)
			SELECT uuidv7(), id, uuidv7(), 'step', 'completed' FROM run`, project)
		require.NoError(t, err)
		_, err = db.Exec(ctx, `INSERT INTO pipelines (project_id, name, slug, cron) VALUES ($1, 'cron', 'cron', '@daily')`, project)
		require.NoError(t, err)
	}
	for _, enabled := range []bool{true, false} {
		_, err := db.Exec(ctx, `INSERT INTO jobs (project_id, name, slug, endpoint_url, cron, enabled)
			VALUES ($1, $2, $2, 'https://example.com', '@daily', $3)`,
			testutil.ID("migration-rows-a"), fmt.Sprintf("cron-%t", enabled), enabled)
		require.NoError(t, err)
	}
	_, err := db.Exec(ctx, `
		WITH org AS (INSERT INTO organizations (external_ref) VALUES ('org-rows') RETURNING id),
		     member AS (INSERT INTO org_members (org_id, user_id, role) SELECT id, 'user', 'admin' FROM org)
		INSERT INTO org_former_members (org_id, user_id) SELECT id, 'gone' FROM org`)
	require.NoError(t, err)
}

func rowCounts(ctx context.Context, t *testing.T, db *pgxpool.Pool) map[string]int {
	t.Helper()
	names, err := queryStrings(ctx, db, `SELECT c.relname FROM pg_class c
		WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p') AND NOT c.relispartition
		  AND c.relname NOT IN ('strait_migrations', 'schema_migrations') ORDER BY 1`)
	require.NoError(t, err)
	counts := make(map[string]int, len(names))
	for _, name := range names {
		var count int
		require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM public.`+name).Scan(&count))
		counts[name] = count
	}
	return counts
}

// tableFiles returns the file of each long table and of their partitions. A rewrite gives a table another file.
func tableFiles(ctx context.Context, t *testing.T, db *pgxpool.Pool) []string {
	t.Helper()
	files, err := queryStrings(ctx, db, `
		SELECT c.relname || ' ' || c.relfilenode
		FROM pg_class c LEFT JOIN pg_inherits i ON i.inhrelid = c.oid
		WHERE c.relnamespace = 'public'::regnamespace AND c.relkind = 'r'
		  AND (c.relname = ANY($1) OR i.inhparent::regclass::text = ANY($1))`, longTables)
	require.NoError(t, err)
	slices.Sort(files)
	return files
}

func queryStrings(ctx context.Context, db *pgxpool.Pool, sql string, args ...any) ([]string, error) {
	var out []string
	if err := db.QueryRow(ctx, `SELECT COALESCE(array_agg(v), '{}') FROM (`+sql+`) AS rows (v)`, args...).Scan(&out); err != nil {
		return nil, fmt.Errorf("query names: %w", err)
	}
	return out, nil
}
