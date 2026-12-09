//go:build integration

package store_test

import (
	"context"
	"strings"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sqlRecorder runs every statement on the pool and keeps the last query, so a test can plan the
// statement the store really sends.
type sqlRecorder struct {
	store.DBTX
	query string
	args  []any
}

func (r *sqlRecorder) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	r.query, r.args = sql, args
	return r.DBTX.Query(ctx, sql, args...)
}

func TestListRunsByJobFilter(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	fixtures := superuserStore(t)
	projectID := testutil.ID("project-run-job-filter")
	jobs := make([]*domain.Job, 0, 12)
	for range 12 {
		jobs = append(jobs, mustCreateJob(t, ctx, fixtures, projectID))
	}
	for i := range 360 {
		mustCreateRun(t, ctx, fixtures, jobs[i%len(jobs)])
	}
	_, err := testDB.Pool.Exec(ctx, `ANALYZE runs`)
	require.NoError(t, err)

	target := jobs[3].ID
	recorder := &sqlRecorder{DBTX: testDB.Pool}
	runs, err := store.New(recorder).ListRunsByProjectScoped(ctx, scopedProject(projectID), nil, nil, nil, nil, nil, &target, nil, nil, nil, 100, nil)
	require.NoError(t, err)

	t.Run("REST-206 lists only the runs of the named job", func(t *testing.T) {
		require.Len(t, runs, 30)
		for _, run := range runs {
			assert.Equal(t, target, run.JobID)
		}
	})

	t.Run("REST-207 the job filter is served by the job index", func(t *testing.T) {
		require.Contains(t, recorder.query, "r.definition_id = ")

		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		// The table is small enough for a sequential scan to win on cost, so turn it off: the
		// plan then shows which index the statement can use, and it must be the job's.
		_, err = tx.Exec(ctx, `SET LOCAL enable_seqscan = off`)
		require.NoError(t, err)

		rows, err := tx.Query(ctx, `EXPLAIN `+recorder.query, recorder.args...)
		require.NoError(t, err)
		defer rows.Close()
		var plan strings.Builder
		for rows.Next() {
			var line string
			require.NoError(t, rows.Scan(&line))
			plan.WriteString(line + "\n")
		}
		require.NoError(t, rows.Err())

		assert.NotContains(t, plan.String(), "Seq Scan on runs")
		assert.Contains(t, plan.String(), "idx_runs_definition_created")
		assert.Contains(t, plan.String(), "definition_id = ")
	})
}
