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
func TestConform_EveryPipelineRunWriterWritesOneEventPerMove(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	p := newKindProject(t, ctx, q)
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
func TestConform_PipelineRunEventCarriesItsRun(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	p := newKindProject(t, ctx, q)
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

// RUNS-255, DB-079: a pipeline run is deleted after every run below it, and takes its steps and their
// rows with it. The events of both tell of it once.
func TestConform_RetentionTakesAPipelineRunAfterItsMembers(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	p := newKindProject(t, ctx, q)
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, query, args...)
		require.NoError(t, err)
	}
	count := func(query string, args ...any) (n int) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx, query, args...).Scan(&n))
		return n
	}
	old, cutoff := time.Now().Add(-40*24*time.Hour), time.Now().Add(-30*24*time.Hour)
	sweep := func() (jobRuns, pipelineRuns int64) {
		t.Helper()
		jobRuns, err := q.DeleteRetainedRuns(ctx, p.scope, store.RunRetentionCutoffs{Finished: cutoff, DeadLetter: cutoff}, 100)
		require.NoError(t, err)
		pipelineRuns, err = q.DeleteRetainedPipelineRuns(ctx, p.scope, cutoff, 100)
		require.NoError(t, err)
		return jobRuns, pipelineRuns
	}
	job := mustCreateJob(t, ctx, q, p.id)
	completed := domain.RunStateCompleted
	step := &domain.PipelineStep{PipelineID: p.pipeline.ID, StepRef: "a", StepType: domain.PipelineStepTypeSleep}
	require.NoError(t, testutil.AddPipelineStep(ctx, q, step))
	member, undo := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &completed}),
		testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &completed})
	parent, child := p.run(t, ctx, q, domain.WfStatusCompleted), p.run(t, ctx, q, domain.WfStatusCompleted)
	stepRun := newID()
	exec(`INSERT INTO pipeline_step_runs (id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id) VALUES ($1, $2, $3, 'a', $4)`,
		stepRun, parent.ID, step.ID, member.ID)
	exec(`INSERT INTO compensation_runs (id, pipeline_run_id, step_run_id, step_ref, compensation_job_id, status, job_run_id)
		VALUES ($1, $2, $3, 'a', $4, 'completed', $5)`, newID(), parent.ID, stepRun, job.ID, undo.ID)
	exec(`UPDATE runs SET parent_run_id = $2, pipeline_step_run_id = $3 WHERE id = $1`, child.ID, parent.ID, stepRun)
	exec(`UPDATE runs SET finished_at = $2, created_at = $2 WHERE id = $1`, parent.ID, old)
	exec(`DELETE FROM runs WHERE id = $1`, p.jobRun.ID)

	// Each member is young once, and alone holds the pipeline run.
	for _, below := range []string{member.ID, undo.ID, child.ID} {
		jobRuns, pipelineRuns := sweep()
		assert.Zero(t, pipelineRuns)
		assert.Zero(t, jobRuns)
		if below == child.ID {
			break
		}
		exec(`UPDATE runs SET finished_at = $2, created_at = $2 WHERE id = $1`, below, old)
		jobRuns, pipelineRuns = sweep()
		assert.EqualValues(t, 1, jobRuns)
		assert.Zero(t, pipelineRuns)
	}
	exec(`UPDATE runs SET finished_at = $2, created_at = $2 WHERE id = $1`, child.ID, old)
	_, pipelineRuns := sweep()
	assert.EqualValues(t, 1, pipelineRuns, "the child first")
	_, pipelineRuns = sweep()
	assert.EqualValues(t, 1, pipelineRuns, "then the run above it")

	assert.Zero(t, count(`SELECT count(*) FROM runs WHERE project_id = $1`, p.id))
	assert.Zero(t, count(`SELECT (SELECT count(*) FROM pipeline_step_runs) + (SELECT count(*) FROM compensation_runs)`))
	for _, id := range []string{parent.ID, child.ID} {
		assert.Equal(t, 1, count(`SELECT count(*) FROM event_outbox WHERE topic = 'pipeline_run.deleted' AND aggregate_id = $1`, id))
	}
	assert.Equal(t, 1, count(`SELECT count(*) FROM event_outbox WHERE topic = 'pipeline_step_run.deleted' AND aggregate_id = $1`, stepRun))
}

// DB-078: a repeated trigger of a pipeline finds the run that holds its key past the window, and takes
// the key of one that has ended and is not being undone.
func TestConform_PipelineTriggerKeyIsTakenOverFromAnEndedRun(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	p := newKindProject(t, ctx, q)
	holder := p.run(t, ctx, q, domain.WfStatusRunning)
	key := store.TriggerKey{ProjectID: p.id, Kind: store.TriggerKeyPipeline, DefinitionID: p.pipeline.ID, Key: "k"}
	heldBy, err := store.ClaimTriggerKey(ctx, testDB.Pool, key, holder.ID)
	require.NoError(t, err)
	require.Empty(t, heldBy)
	_, err = testDB.Pool.Exec(ctx, `UPDATE trigger_keys SET expires_at = now() - interval '1 hour' WHERE project_id = $1`, p.id)
	require.NoError(t, err)
	for _, held := range []string{
		`state = 'running'`, `state = 'paused'`, `state = 'failed', failure_reason = 'job_error', undo_state = 'running'`,
	} {
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET `+held+` WHERE id = $1`, holder.ID)
		require.NoError(t, err)
		heldBy, err := store.ClaimTriggerKey(ctx, testDB.Pool, key, newID())
		require.NoError(t, err)
		assert.Equal(t, holder.ID, heldBy, held)
	}
	_, err = testDB.Pool.Exec(ctx, `UPDATE runs SET undo_state = 'done' WHERE id = $1`, holder.ID)
	require.NoError(t, err)
	heldBy, err = store.ClaimTriggerKey(ctx, testDB.Pool, key, newID())
	require.NoError(t, err)
	assert.Empty(t, heldBy)
}
