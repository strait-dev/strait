//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// A step run finishes by writing its status, output and end time. No index may name one of those
// columns, or finishing a step writes an entry in every index of the table. A step run is looked up
// by its pipeline run, so the unique key on (pipeline_run_id, step_ref) serves the status filters of
// one run, which see a handful of rows.
func TestConform_PipelineStepRunFinishIsHOT(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	// A HOT update needs room on the page of the row, and the fill factor leaves a
	// little. Pruning makes more once a page is full, but it needs the cleanup lock of
	// the page, which a busy shared server does not always give. Few enough step runs
	// to fit in the room the fill factor leaves need no pruning, so the count depends
	// on the index layout alone.
	const steps = 8
	ids := make([]string, 0, steps)
	for range steps {
		_, _, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-step-hot"), domain.StepRunning)
		ids = append(ids, stepRun.ID)
	}

	conn, err := testDB.Pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	counts := func() (updates, hot int64) {
		_, err := conn.Exec(ctx, `SELECT pg_stat_force_next_flush()`)
		require.NoError(t, err)
		require.NoError(t, conn.QueryRow(ctx,
			`SELECT n_tup_upd, n_tup_hot_upd FROM pg_stat_user_tables WHERE relname = 'pipeline_step_runs'`).Scan(&updates, &hot))
		return updates, hot
	}

	t.Run("RUNS-189 finishing a step run writes no index entry", func(t *testing.T) {
		queries := store.New(conn)
		updatesBefore, hotBefore := counts()
		for _, id := range ids {
			require.NoError(t, queries.UpdateStepRunStatus(ctx, id, domain.StepCompleted, map[string]any{"output": []byte(`{"ok":true}`)}))
		}
		updatesAfter, hotAfter := counts()

		require.EqualValues(t, steps, updatesAfter-updatesBefore)
		assert.EqualValues(t, steps, hotAfter-hotBefore)
	})

	t.Run("RUNS-189 no index is kept on the status of a step run", func(t *testing.T) {
		var found bool
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND indexname = 'idx_step_runs_pipeline_run_status')`).Scan(&found))
		assert.False(t, found, "status in an index makes every step transition write an entry in every index")
	})

	t.Run("RUNS-189 the status filters of one pipeline run still use an index", func(t *testing.T) {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		_, err = tx.Exec(ctx, `SET LOCAL enable_seqscan = off`)
		require.NoError(t, err)
		rows, err := tx.Query(ctx,
			`EXPLAIN SELECT step_ref FROM pipeline_step_runs WHERE pipeline_run_id = '00000000-0000-0000-0000-000000000001'::uuid AND status = 'failed'`)
		require.NoError(t, err)
		defer rows.Close()
		var plan string
		for rows.Next() {
			var line string
			require.NoError(t, rows.Scan(&line))
			plan += line + "\n"
		}
		require.NoError(t, rows.Err())
		assert.NotContains(t, plan, "Seq Scan")
	})
}
