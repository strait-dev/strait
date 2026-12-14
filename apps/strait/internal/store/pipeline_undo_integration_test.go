//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestPipelineUndoRows(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	project, other := testutil.ID("undo"), testutil.ID("undo-other")
	scope, err := store.NewProjectScope(project)
	require.NoError(t, err)
	foreign, err := store.NewProjectScope(other)
	require.NoError(t, err)
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &project})
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &project})
	step := &domain.PipelineStep{
		PipelineID: wf.ID, StepRef: "charge", StepType: domain.PipelineStepTypeJob, JobID: job.ID, CompensationJobID: job.ID,
		RetryBackoff: domain.RetryBackoffFixed, RetryInitialDelaySecs: 30, RetryMaxDelaySecs: 90,
	}
	require.NoError(t, q.CreatePipelineStep(ctx, step))
	require.NoError(t, q.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))

	newRun := func(t *testing.T, status domain.PipelineRunStatus) *domain.PipelineRun {
		t.Helper()
		run := &domain.PipelineRun{ID: newID(), PipelineID: wf.ID, PipelineVersion: wf.Version, ProjectID: project, Status: status, TriggeredBy: domain.TriggerManual}
		if status == domain.WfStatusFailed {
			run.FailureReason = domain.FailureReasonJobError
		}
		require.NoError(t, q.CreatePipelineRun(ctx, run))
		return run
	}
	undoTimers := func(t *testing.T, runID string) (n int, dueIn float64) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT count(*), COALESCE(max(extract(epoch FROM fire_at - now())), 0)::float8
			FROM timers WHERE kind = 'undo' AND subject_id = $1`, runID).Scan(&n, &dueIn))
		return n, dueIn
	}

	t.Run("PIPE-158 only a final run that did not complete starts an undo, once and in its own project", func(t *testing.T) {
		for status, want := range map[domain.PipelineRunStatus]bool{
			domain.WfStatusRunning: false, domain.WfStatusPaused: false, domain.WfStatusCompleted: false,
			domain.WfStatusFailed: true, domain.WfStatusTimedOut: true, domain.WfStatusCanceled: true,
		} {
			run := newRun(t, status)
			begun, err := q.BeginPipelineUndo(ctx, foreign, run.ID)
			require.NoError(t, err)
			assert.False(t, begun, "another project starts nothing")
			begun, err = q.BeginPipelineUndo(ctx, scope, run.ID)
			require.NoError(t, err)
			assert.Equal(t, want, begun, status)
			again, err := q.BeginPipelineUndo(ctx, scope, run.ID)
			require.NoError(t, err)
			assert.False(t, again)
			n, _ := undoTimers(t, run.ID)
			assert.Equal(t, want, n == 1, status)
		}
	})

	t.Run("PIPE-160 a wake brings the undo forward and never back, and an ended undo has no wake", func(t *testing.T) {
		run := newRun(t, domain.WfStatusFailed)
		_, err := q.BeginPipelineUndo(ctx, scope, run.ID)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `DELETE FROM timers WHERE subject_id = $1`, run.ID)
		require.NoError(t, err)

		for _, wake := range []struct {
			delay time.Duration
			due   float64
		}{{time.Minute, 60}, {20 * time.Second, 20}, {time.Hour, 20}} {
			require.NoError(t, q.WakePipelineUndo(ctx, scope, run.ID, wake.delay))
			_, due := undoTimers(t, run.ID)
			assert.InDelta(t, wake.due, due, 5)
		}
		require.ErrorIs(t, q.EndPipelineUndo(ctx, foreign, run.ID, domain.UndoDone), store.ErrPipelineRunStatusConflict)
		require.NoError(t, q.EndPipelineUndo(ctx, scope, run.ID, domain.UndoDone))
		require.ErrorIs(t, q.EndPipelineUndo(ctx, scope, run.ID, domain.UndoFailed), store.ErrPipelineRunStatusConflict)
		_, err = testDB.Pool.Exec(ctx, `DELETE FROM timers WHERE subject_id = $1`, run.ID)
		require.NoError(t, err)
		require.NoError(t, q.WakePipelineUndo(ctx, scope, run.ID, 0))
		n, _ := undoTimers(t, run.ID)
		assert.Zero(t, n)

		var states []string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT array_agg(payload->>'undo_state' ORDER BY id) FROM event_outbox
			WHERE topic = 'pipeline_run.undo_changed' AND aggregate_id = $1`, run.ID).Scan(&states))
		assert.Equal(t, []string{"running", "done"}, states, "each move of the undo is one event")
	})

	t.Run("PIPE-162 a saved plan is kept, and a step that started is not started again", func(t *testing.T) {
		run := newRun(t, domain.WfStatusFailed)
		stepRun := testutil.MustCreatePipelineStepRun(t, ctx, q, run.ID, step.ID, &testutil.PipelineStepRunOpts{StepRef: new("charge")})
		planned := domain.CompensationRun{
			ID: newID(), PipelineRunID: run.ID, StepRunID: stepRun.ID, StepRef: "charge", CompensationJobID: job.ID,
			Input: json.RawMessage(`{"first":true}`),
		}
		require.NoError(t, q.CreateUndoSteps(ctx, scope, []domain.CompensationRun{planned}))
		second := planned
		second.ID, second.Input = newID(), json.RawMessage(`{"first":false}`)
		require.NoError(t, q.CreateUndoSteps(ctx, scope, []domain.CompensationRun{second}))

		jobRun := testutil.MustCreateRun(t, ctx, q, job, nil)
		require.NoError(t, q.StartUndoSteps(ctx, scope, []string{planned.ID}, []string{jobRun.ID}))
		require.ErrorIs(t, q.StartUndoSteps(ctx, scope, []string{planned.ID}, []string{jobRun.ID}), store.ErrStepRunStarted)
		require.NoError(t, q.SettleUndoSteps(ctx, scope, run.ID))

		steps, err := q.ListUndoSteps(ctx, scope, run.ID)
		require.NoError(t, err)
		require.Len(t, steps, 1)
		assert.Equal(t, planned.ID, steps[0].ID)
		assert.JSONEq(t, `{"first":true}`, string(steps[0].Input))
		assert.Equal(t, domain.CompensationRunning, steps[0].Status, "its job has not ended")
		assert.Equal(t, jobRun.ID, steps[0].JobRunID)

		hidden, err := q.ListUndoSteps(ctx, foreign, run.ID)
		require.NoError(t, err)
		assert.Empty(t, hidden)
		work, err := q.ListUndoStepWork(ctx, foreign, run.ID)
		require.NoError(t, err)
		assert.Empty(t, work)
	})

	t.Run("PIPE-099 the reaper reads what a step set about its retries", func(t *testing.T) {
		run := newRun(t, domain.WfStatusRunning)
		stepRun := testutil.MustCreatePipelineStepRun(t, ctx, q, run.ID, step.ID, &testutil.PipelineStepRunOpts{StepRef: new("charge")})
		settings, err := q.ListRetrySettingsOfSteps(ctx, store.NewSystemScope("test"), []string{stepRun.ID, newID()})
		require.NoError(t, err)
		require.Len(t, settings, 1)
		got := settings[stepRun.ID]
		assert.Equal(t, domain.RetryBackoffFixed, got.RetryBackoff)
		assert.Equal(t, []int{30, 90}, []int{got.RetryInitialDelaySecs, got.RetryMaxDelaySecs})
	})
}
