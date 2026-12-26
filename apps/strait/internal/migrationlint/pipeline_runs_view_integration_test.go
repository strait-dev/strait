//go:build integration

package migrationlint_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// pipelineRunsViewVersions are the migration that makes pipeline_runs a view and the one before it.
func pipelineRunsViewVersions(t *testing.T) (before, view uint) {
	t.Helper()
	files, err := store.MigrationFiles(nil)
	require.NoError(t, err)
	for _, file := range files {
		if strings.HasSuffix(file.Name, "_pipeline_runs_view") {
			return before, file.Version
		}
		before = file.Version
	}
	require.Fail(t, "the migration is gone")
	return 0, 0
}

func textRows(t *testing.T, ctx context.Context, pool *pgxpool.Pool, query string) []string {
	t.Helper()
	rows, err := pool.Query(ctx, query)
	require.NoError(t, err)
	found, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return found
}

// DB-070: the migration moves every pipeline run into runs and its down migration moves them back,
// with the rows that hang off them, and neither writes an event nor touches a job run.
func TestPipelineRunsViewMovesEveryRowBothWays(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	tdb, err := testutil.SetupSharedTestDB(ctx, migrationsRelPath, "migrationlint-pipeline-runs-view")
	require.NoError(t, err)
	defer tdb.Cleanup(ctx)
	require.NoError(t, tdb.CleanTables(ctx))

	before, view := pipelineRunsViewVersions(t)
	m := newFileMigrator(t, tdb.ConnStr)
	require.NoError(t, m.Migrate(before))
	_, err = tdb.Pool.Exec(ctx, `
		INSERT INTO pipelines (id, project_id, name, slug)
			VALUES ('00000000-0000-7000-8000-000000000001', '00000000-0000-7000-8000-0000000000a1', 'p', 'p');
		INSERT INTO pipeline_versions (id, pipeline_id, version, project_id, name, slug, enabled, timeout_secs, max_concurrent_runs, undo_on_failure)
			SELECT 'v' || v, '00000000-0000-7000-8000-000000000001', v, '00000000-0000-7000-8000-0000000000a1', 'p', 'p', true, 0, 0, v = 2
			FROM generate_series(1, 2) v;
		INSERT INTO pipeline_snapshots (id, pipeline_id, project_id, definition)
			VALUES ('00000000-0000-7000-8000-0000000000c1', '00000000-0000-7000-8000-000000000001', '00000000-0000-7000-8000-0000000000a1', '{}');
		INSERT INTO pipeline_steps (id, pipeline_id, step_ref)
			VALUES ('00000000-0000-7000-8000-0000000000d1', '00000000-0000-7000-8000-000000000001', 'a');
		INSERT INTO jobs (id, project_id, name, slug, endpoint_url)
			VALUES ('00000000-0000-7000-8000-0000000000e1', '00000000-0000-7000-8000-0000000000a1', 'j', 'j', 'https://example.com');
		INSERT INTO runs (id, definition_id, project_id)
			VALUES ('00000000-0000-7000-8000-0000000000e2', '00000000-0000-7000-8000-0000000000e1', '00000000-0000-7000-8000-0000000000a1');

		-- A run in each status, with every column set on them and none on a second one.
		INSERT INTO pipeline_runs (id, pipeline_id, project_id, environment_id, status, triggered_by, payload, error, started_at,
				finished_at, expires_at, created_at, pipeline_version, max_parallel_steps, created_by, pipeline_version_id, tags,
				trace_context, pipeline_snapshot_id, expected_completion_at, failure_reason, undo_on_failure, cache_version)
			SELECT uuidv7(), '00000000-0000-7000-8000-000000000001', '00000000-0000-7000-8000-0000000000a1', uuidv7(), s, 'cron', '{"n": 1}', 'boom',
				now() - interval '2 hours', now() - interval '1 hour', now(), now() - interval '3 hours', 2, 4, 'user:1', 'v2',
				jsonb_build_object('cron_fire_key', s), '{"t": "1"}', '00000000-0000-7000-8000-0000000000c1', now(),
				CASE s WHEN 'failed' THEN 'job_error' END, true, 7
			FROM unnest(ARRAY['running', 'paused', 'completed', 'failed', 'timed_out', 'canceled']) s;
		INSERT INTO pipeline_runs (pipeline_id, project_id, status, failure_reason)
			SELECT '00000000-0000-7000-8000-000000000001', '00000000-0000-7000-8000-0000000000a1', s, CASE s WHEN 'failed' THEN 'system_error' END
			FROM unnest(ARRAY['running', 'paused', 'completed', 'failed', 'timed_out', 'canceled']) s;
		UPDATE pipeline_runs SET undo_state = 'running' WHERE status = 'failed' AND pipeline_version = 2;

		INSERT INTO pipeline_step_runs (pipeline_run_id, pipeline_step_id, step_ref)
			SELECT id, '00000000-0000-7000-8000-0000000000d1', 'a' FROM pipeline_runs;
		INSERT INTO pipeline_run_labels (pipeline_run_id, label_key, label_value) SELECT id, 'k', 'v' FROM pipeline_runs;
		INSERT INTO pipeline_step_approvals (id, pipeline_run_id, pipeline_step_run_id)
			SELECT id::text, pipeline_run_id, id FROM pipeline_step_runs;
		-- A retry held by the undo of its run, and a child of a step.
		INSERT INTO pipeline_runs (pipeline_id, project_id, pipeline_version, undo_on_failure, retry_of_run_id, waits_for_undo_of)
			SELECT pipeline_id, project_id, 2, true, id, id FROM pipeline_runs WHERE undo_state = 'running';
		INSERT INTO pipeline_runs (pipeline_id, project_id, parent_pipeline_run_id, parent_step_run_id)
			SELECT r.pipeline_id, r.project_id, r.id, s.id FROM pipeline_runs r JOIN pipeline_step_runs s ON s.pipeline_run_id = r.id
			WHERE r.status = 'running' AND r.pipeline_version = 2`)
	require.NoError(t, err)

	const (
		runs  = `SELECT (to_jsonb(p) - 'cache_version' - 'kind' - 'index_state')::text FROM pipeline_runs p ORDER BY id`
		whole = `SELECT to_jsonb(p)::text FROM pipeline_runs p ORDER BY id`
		jobs  = `SELECT to_jsonb(r)::text FROM runs r WHERE kind = 'job' ORDER BY id`
		// What points at the runs, and the events their changes wrote.
		around = `
			SELECT 'step ' || to_jsonb(s)::text FROM pipeline_step_runs s
			UNION ALL SELECT 'label ' || to_jsonb(l)::text FROM pipeline_run_labels l
			UNION ALL SELECT 'approval ' || to_jsonb(a)::text FROM pipeline_step_approvals a
			UNION ALL SELECT 'event ' || id::text FROM event_outbox
			ORDER BY 1`
	)
	stored, job, rest := textRows(t, ctx, tdb.Pool, runs), textRows(t, ctx, tdb.Pool, jobs), textRows(t, ctx, tdb.Pool, around)
	require.Len(t, stored, 14)

	require.NoError(t, m.Migrate(view))
	up := textRows(t, ctx, tdb.Pool, whole)
	t.Run("DB-070 the view shows every pipeline run as the table did", func(t *testing.T) {
		assert.Equal(t, stored, textRows(t, ctx, tdb.Pool, runs))
		assert.Equal(t, job, textRows(t, ctx, tdb.Pool, jobs))
		assert.Equal(t, rest, textRows(t, ctx, tdb.Pool, around))
		assert.Equal(t, []string{"0"}, textRows(t, ctx, tdb.Pool,
			`SELECT count(*)::text FROM pipeline_runs WHERE cache_version <= 7`), "a version never goes back")
	})

	require.NoError(t, m.Migrate(before))
	t.Run("DB-070 the down migration gives the table its rows back", func(t *testing.T) {
		assert.Equal(t, stored, textRows(t, ctx, tdb.Pool, runs))
		assert.Equal(t, job, textRows(t, ctx, tdb.Pool, jobs))
		assert.Equal(t, rest, textRows(t, ctx, tdb.Pool, around))
		assert.Equal(t, []string{"0"}, textRows(t, ctx, tdb.Pool, `SELECT count(*)::text FROM runs WHERE kind = 'pipeline'`))
	})

	require.NoError(t, m.Migrate(view))
	t.Run("DB-070 a second up gives the same rows, their versions too", func(t *testing.T) {
		assert.Equal(t, up, textRows(t, ctx, tdb.Pool, whole))
		assert.Equal(t, rest, textRows(t, ctx, tdb.Pool, around))
	})
}
