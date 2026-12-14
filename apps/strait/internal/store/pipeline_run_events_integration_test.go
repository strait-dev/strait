//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// pipelineRunEventLog is the events of one pipeline run in the order they were written, each as its
// topic, the state it left, the state it entered and the undo state.
func pipelineRunEventLog(t *testing.T, ctx context.Context, runID string) []string {
	t.Helper()
	rows, err := testDB.Pool.Query(ctx, `
		SELECT concat_ws(' ', split_part(topic, '.', 2), payload->>'from', payload->>'state', payload->>'undo_state')
		FROM event_outbox WHERE aggregate_type = 'pipeline_run' AND aggregate_id = $1 ORDER BY seq`, runID)
	require.NoError(t, err)
	events, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return events
}

// PIPE-191, RUNS-014: each writer of a pipeline run writes one event for each move it makes, and none
// for a move it did not make.
func TestEveryPipelineRunWriterWritesOneEventPerMove(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	p := newViewProject(t, ctx, q)
	failed := map[string]any{"finished_at": time.Now(), "failure_reason": domain.FailureReasonJobError}

	t.Run("PIPE-191 create, move and a lost move", func(t *testing.T) {
		run := p.run(t, ctx, q, domain.WfStatusRunning)
		require.NoError(t, q.UpdatePipelineRunStatusScoped(ctx, p.scope, run.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil))
		require.ErrorIs(t, q.UpdatePipelineRunStatusScoped(ctx, p.scope, run.ID, domain.WfStatusRunning, domain.WfStatusFailed, failed),
			store.ErrPipelineRunStatusConflict)
		require.NoError(t, q.UpdatePipelineRunStatusScoped(ctx, p.scope, run.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil),
			"a move already made")
		assert.Equal(t, []string{"created running", "state_changed running paused"}, pipelineRunEventLog(t, ctx, run.ID))
	})

	t.Run("PIPE-191 the undo of a failed run", func(t *testing.T) {
		run := p.run(t, ctx, q, domain.WfStatusRunning)
		require.NoError(t, q.UpdatePipelineRunStatusScoped(ctx, p.scope, run.ID, domain.WfStatusRunning, domain.WfStatusFailed, failed))
		for _, want := range []bool{true, false} {
			begun, err := q.BeginPipelineUndoOnFailure(ctx, p.scope, run.ID)
			require.NoError(t, err)
			assert.Equal(t, want, begun)
		}
		require.NoError(t, q.EndPipelineUndo(ctx, p.scope, run.ID, domain.UndoDone))
		require.ErrorIs(t, q.EndPipelineUndo(ctx, p.scope, run.ID, domain.UndoDone), store.ErrPipelineRunStatusConflict)
		assert.Equal(t, []string{
			"created running", "state_changed running failed", "undo_changed failed running", "undo_changed failed done",
		}, pipelineRunEventLog(t, ctx, run.ID))
	})

	t.Run("PIPE-191 many completed in one statement", func(t *testing.T) {
		first, second := p.run(t, ctx, q, domain.WfStatusRunning), p.run(t, ctx, q, domain.WfStatusPaused)
		completed, err := q.CompleteFinishedPipelineRuns(ctx, p.scope, []store.PipelineRunHeld{
			{ID: first.ID, Status: domain.WfStatusRunning}, {ID: second.ID, Status: domain.WfStatusRunning},
		}, time.Now())
		require.NoError(t, err)
		assert.Equal(t, []string{first.ID}, completed)
		assert.Equal(t, []string{"created running", "state_changed running completed"}, pipelineRunEventLog(t, ctx, first.ID))
		assert.Equal(t, []string{"created paused"}, pipelineRunEventLog(t, ctx, second.ID))
	})

	t.Run("PIPE-191 a pipeline deleted with its runs", func(t *testing.T) {
		other := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &p.id})
		status := domain.WfStatusCompleted
		run := testutil.MustCreatePipelineRun(t, ctx, q, other.ID, &testutil.PipelineRunOpts{ProjectID: &p.id, Status: &status})
		require.NoError(t, q.DeletePipeline(ctx, other.ID))
		assert.Equal(t, []string{"created completed", "deleted completed"}, pipelineRunEventLog(t, ctx, run.ID))
	})

	t.Run("PIPE-191 a run and its event roll back together", func(t *testing.T) {
		run := testutil.BuildPipelineRun(p.pipeline.ID, &testutil.PipelineRunOpts{ProjectID: &p.id})
		require.ErrorIs(t, q.WithTx(ctx, func(ctx context.Context, tx store.DBTX) error {
			require.NoError(t, store.New(tx).CreatePipelineRun(ctx, run))
			return context.Canceled
		}), context.Canceled)
		assert.Empty(t, pipelineRunEventLog(t, ctx, run.ID))
	})
}

// PIPE-191: an event says what its run says, and names the environment of the run.
func TestPipelineRunEventCarriesItsRun(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	p := newViewProject(t, ctx, q)
	run := p.run(t, ctx, q, domain.WfStatusRunning)
	require.NoError(t, q.UpdatePipelineRunStatusScoped(ctx, p.scope, run.ID, domain.WfStatusRunning, domain.WfStatusFailed, map[string]any{
		"finished_at": time.Now(), "failure_reason": domain.FailureReasonJobError,
	}))
	var differing int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT count(*) FROM event_outbox e JOIN runs r ON r.id::text = e.aggregate_id
		WHERE e.topic = 'pipeline_run.state_changed' AND r.id = $1
		  AND (e.project_id IS DISTINCT FROM r.project_id OR e.environment_id IS DISTINCT FROM r.environment_id
		    OR e.payload <> jsonb_build_object(
			'from', 'running', 'state', r.state, 'undo_state', r.undo_state, 'failure_reason', r.failure_reason,
			'pipeline_run_id', r.id, 'pipeline_id', r.definition_id, 'project_id', r.project_id,
			'triggered_by', r.triggered_by, 'created_at', r.created_at, 'started_at', r.started_at, 'finished_at', r.finished_at))`,
		run.ID).Scan(&differing))
	assert.Zero(t, differing)
	assert.Len(t, pipelineRunEventLog(t, ctx, run.ID), 2)
}
