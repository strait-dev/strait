//go:build integration

package store_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// explainingDB keeps the plan of each statement before it runs it.
type explainingDB struct {
	store.DBTX
	t     *testing.T
	plans []string
}

func (d *explainingDB) explain(ctx context.Context, sql string, args []any) {
	d.t.Helper()
	rows, err := d.DBTX.Query(ctx, "EXPLAIN (COSTS OFF) "+sql, args...)
	require.NoError(d.t, err)
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(d.t, err)
	d.plans = append(d.plans, strings.Join(lines, "\n"))
}

func (d *explainingDB) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	d.explain(ctx, sql, args)
	return d.DBTX.Exec(ctx, sql, args...)
}

func (d *explainingDB) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	d.explain(ctx, sql, args)
	return d.DBTX.QueryRow(ctx, sql, args...)
}

func (d *explainingDB) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	d.explain(ctx, sql, args)
	return d.DBTX.Query(ctx, sql, args...)
}

// The release of due runs looks up the pipeline run of each due run by index. It runs all the time, so it must not
// read the whole runs table to find the pipeline runs that are paused.
func TestReleaseOfDueRunsReadsNoWholeTable_PIPE312(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	mustCreateJob(t, ctx, q, testutil.ID("project-release-plan"))
	require.NoError(t, pgx.BeginFunc(ctx, testDB.Pool, func(tx pgx.Tx) error {
		// The rows need no definition of a pipeline: the plan depends on their number alone.
		for _, statement := range []string{
			`SET LOCAL session_replication_role = replica`,
			`INSERT INTO runs (id, project_id, kind, definition_id, state, created_at, scheduled_at, attempt)
			 SELECT gen_random_uuid(), project_id, 'job', id, 'scheduled', now(), now() - g * interval '1 second', 0
			 FROM jobs, generate_series(1, 20000) g`,
			`INSERT INTO runs (id, project_id, kind, definition_id, state, created_at, attempt)
			 SELECT gen_random_uuid(), project_id, 'pipeline', gen_random_uuid(), 'running', now(), 1
			 FROM jobs, generate_series(1, 20000) g`,
			`INSERT INTO pipeline_step_runs (id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status)
			 SELECT gen_random_uuid(), p.id, gen_random_uuid(), 's', r.id, 'running'
			 FROM (SELECT id, row_number() OVER () n FROM runs WHERE kind = 'pipeline') p
			 JOIN (SELECT id, row_number() OVER () n FROM runs WHERE kind = 'job') r USING (n)`,
		} {
			if _, err := tx.Exec(ctx, statement); err != nil {
				return err
			}
		}
		return nil
	}))
	_, err := testDB.Pool.Exec(ctx, `ANALYZE runs, pipeline_step_runs`)
	require.NoError(t, err)

	db := &explainingDB{DBTX: testDB.Pool, t: t}
	_, _, err = store.New(db).NextRunDelay(ctx)
	require.NoError(t, err)
	released, err := store.ActivateScheduledRuns(ctx, db, 100)
	require.NoError(t, err)
	assert.Len(t, released, 100)
	_, err = store.WakeSnoozedRuns(ctx, db, 100)
	require.NoError(t, err)

	require.Len(t, db.plans, 3)
	for _, plan := range db.plans {
		assert.NotContains(t, plan, "Seq Scan on runs")
		assert.NotContains(t, plan, "Seq Scan on pipeline_step_runs")
	}
}
