//go:build integration

package pipelines_test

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

// wholeRun is every stored field of a pipeline run and its step runs.
func (s *timerStack) wholeRun(t *testing.T, pipelineRunID string) string {
	t.Helper()
	var all string
	require.NoError(t, s.db.Pool.QueryRow(context.Background(), `
		SELECT (SELECT to_jsonb(w) FROM pipeline_runs w WHERE w.id = $1)::text
		    || (SELECT jsonb_agg(to_jsonb(s) ORDER BY s.id) FROM pipeline_step_runs s WHERE s.pipeline_run_id = $1)::text`,
		pipelineRunID).Scan(&all))
	return all
}

func (s *timerStack) stepStatuses(t *testing.T, pipelineRunID string) map[string]domain.StepRunStatus {
	t.Helper()
	statuses, err := s.queries.ListStepRunStatusesByPipelineRun(context.Background(), pipelineRunID)
	require.NoError(t, err)
	return statuses
}

func TestCancelPipelineRun(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-133 RUNS-160 a cancel ends the run at once, then undoes it, and a late result is kept and ignored", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, s.undoable(t, "done"), jobStep("busy", "done"), jobStep("later", "busy"))
		s.finish(t, run.ID, "done", domain.RunStateCompleted, `{"n":1}`)
		busy := s.step(t, run.ID, "busy").JobRunID
		s.begin(t, busy, time.Hour)

		ended, err := s.cancelRuns(ctx, run.ID)

		require.NoError(t, err)
		require.Equal(t, []string{run.ID}, ended)
		canceled := s.load(t, run.ID)
		require.Equal(t, domain.WfStatusCanceled, canceled.Status, "the run is canceled before anything is undone")
		require.Equal(t, domain.UndoRunning, canceled.UndoState)
		require.Equal(t, map[string]domain.StepRunStatus{
			"done": domain.StepCompleted, "busy": domain.StepCanceled, "later": domain.StepCanceled,
		}, s.stepStatuses(t, run.ID))
		require.Equal(t, domain.RunStateCanceled, s.runState(t, busy))

		kept, err := s.queries.RecordLateRunResult(ctx, projectScope(t, s.project), busy, 1, json.RawMessage(`{"status":"completed","result":{"n":2}}`))
		require.NoError(t, err)
		require.True(t, kept)
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "busy"), domain.RunStateCompleted, json.RawMessage(`{"n":2}`)))
		assert.Equal(t, domain.StepCanceled, s.step(t, run.ID, "busy").Status)
		assert.Equal(t, domain.StepCanceled, s.step(t, run.ID, "later").Status)

		require.Equal(t, 1, s.due(t))
		s.finishUndo(t, run.ID, "done", domain.RunStateCompleted)
		undone := s.load(t, run.ID)
		assert.Equal(t, domain.WfStatusCanceled, undone.Status)
		assert.Equal(t, domain.UndoDone, undone.UndoState)
	})

	for _, state := range []domain.RunStateName{domain.RunStateCompleted, domain.RunStateFailed} {
		t.Run("PIPE-133 a cancel moves no run that already ended as "+string(state), func(t *testing.T) {
			s := newTimerStack(t)
			run := s.run(t, s.undoable(t, "a"))
			s.finish(t, run.ID, "a", state, "")
			before := s.wholeRun(t, run.ID)

			ended, err := s.cancelRuns(ctx, run.ID)

			require.NoError(t, err)
			assert.Empty(t, ended)
			assert.Equal(t, before, s.wholeRun(t, run.ID))
		})
	}
}

func TestRetryMakesALinkedRun(t *testing.T) {
	ctx := context.Background()

	// halfDone is a failed run of a, b after a, c after b and d after a: a and d completed and b failed.
	halfDone := func(t *testing.T, s *timerStack) *domain.PipelineRun {
		t.Helper()
		b := jobStep("b", "a")
		run := s.run(t, jobStep("a"), jobStep("d", "a"), b, jobStep("c", "b"))
		s.finish(t, run.ID, "a", domain.RunStateCompleted, `{"from":"a"}`)
		s.finish(t, run.ID, "d", domain.RunStateCompleted, `{"from":"d"}`)
		s.finish(t, run.ID, "b", domain.RunStateFailed, "")
		require.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
		return run
	}

	for _, tc := range []struct {
		name  string
		retry func(*timerStack, string) (*domain.PipelineRun, error)
		want  map[string]domain.StepRunStatus
	}{
		{
			"PIPE-136 a retry of the run runs what did not complete",
			func(s *timerStack, id string) (*domain.PipelineRun, error) { return s.engine.RetryPipelineRun(ctx, id) },
			map[string]domain.StepRunStatus{"a": domain.StepCompleted, "d": domain.StepCompleted, "b": domain.StepRunning, "c": domain.StepWaiting},
		},
		{
			"PIPE-135 a retry of a completed step runs it too",
			func(s *timerStack, id string) (*domain.PipelineRun, error) {
				return s.engine.RetryPipelineStep(ctx, id, "d")
			},
			map[string]domain.StepRunStatus{"a": domain.StepCompleted, "d": domain.StepRunning, "b": domain.StepRunning, "c": domain.StepWaiting},
		},
		{
			"PIPE-135 a replay runs the step and all that follow it",
			func(s *timerStack, id string) (*domain.PipelineRun, error) {
				return s.engine.ReplayPipelineSteps(ctx, id, "a")
			},
			map[string]domain.StepRunStatus{"a": domain.StepRunning, "d": domain.StepWaiting, "b": domain.StepWaiting, "c": domain.StepWaiting},
		},
	} {
		t.Run(tc.name+" in a linked run and the old one stays as it ended", func(t *testing.T) {
			s := newTimerStack(t)
			old := halfDone(t, s)
			before := s.wholeRun(t, old.ID)

			retry, err := tc.retry(s, old.ID)

			require.NoError(t, err)
			assert.Equal(t, old.ID, s.load(t, retry.ID).RetryOfRunID)
			assert.Equal(t, tc.want, s.stepStatuses(t, retry.ID))
			if tc.want["a"] == domain.StepCompleted {
				assert.JSONEq(t, `{"from":"a"}`, string(s.step(t, retry.ID, "a").Output))
			}
			assert.Equal(t, before, s.wholeRun(t, old.ID))
		})
	}

	t.Run("PIPE-135 a step that a completed step depends on is refused", func(t *testing.T) {
		s := newTimerStack(t)
		old := halfDone(t, s)
		before := s.footprint(t)
		_, err := s.engine.RetryPipelineStep(ctx, old.ID, "a")
		require.ErrorIs(t, err, domain.ErrRetryRefused)
		_, err = s.engine.RetryPipelineStep(ctx, old.ID, "missing")
		require.ErrorIs(t, err, domain.ErrRetryRefused)
		assert.Equal(t, before, s.footprint(t))
	})

	t.Run("PIPE-136 a run that is not over is refused", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("a"))
		_, err := s.engine.RetryPipelineRun(ctx, run.ID)
		require.ErrorIs(t, err, domain.ErrRetryRefused)
		assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))
	})

	t.Run("PIPE-136 a canceled run is retried", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("a"), jobStep("b", "a"))
		s.finish(t, run.ID, "a", domain.RunStateCompleted, `{}`)
		_, err := s.cancelRuns(ctx, run.ID)
		require.NoError(t, err)

		retry, err := s.engine.RetryPipelineRun(ctx, run.ID)

		require.NoError(t, err)
		assert.Equal(t, map[string]domain.StepRunStatus{"a": domain.StepCompleted, "b": domain.StepRunning}, s.stepStatuses(t, retry.ID))
		assert.Equal(t, domain.WfStatusCanceled, s.status(t, run.ID))
	})
}

func TestStepRunTakesThePipelineDeadline(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name               string
		pipeline, job, got int
	}{
		{"the pipeline ends first", 600, 3600, 600},
		{"the job run ends first", 3600, 600, 600},
		{"only the pipeline has one", 600, 0, 600},
		{"only the job has one", 0, 600, 600},
		{"neither has one", 0, 0, 0},
	} {
		t.Run("DISP-080 "+tc.name, func(t *testing.T) {
			s := newTimerStack(t)
			wf := testutil.MustCreatePipeline(t, ctx, s.queries, &testutil.PipelineOpts{ProjectID: &s.project})
			testutil.MustCreatePipelineStep(t, ctx, s.queries, wf.ID, &testutil.PipelineStepOpts{JobID: &s.jobID})
			_, err := s.db.Pool.Exec(ctx, `UPDATE pipelines SET timeout_secs = $2 WHERE id = $1`, wf.ID, tc.pipeline)
			require.NoError(t, err)
			_, err = s.db.Pool.Exec(ctx, `UPDATE jobs SET run_timeout_secs = NULLIF($2, 0) WHERE id = $1`, s.jobID, tc.job)
			require.NoError(t, err)
			require.NoError(t, s.queries.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))

			run, err := s.engine.TriggerPipeline(ctx, wf.ID, s.project, nil, domain.TriggerManual, nil, nil)

			require.NoError(t, err)
			var left float64
			require.NoError(t, s.db.Pool.QueryRow(ctx, `
				SELECT COALESCE(extract(epoch FROM r.deadline_at - now()), 0)::float8
				FROM runs r JOIN pipeline_step_runs s ON s.job_run_id = r.id WHERE s.pipeline_run_id = $1`, run.ID).Scan(&left))
			assert.InDelta(t, tc.got, left, 30)
			if tc.pipeline > 0 {
				require.Len(t, s.timers(t)[store.TimerPipelineTimeout], 1)
			}
		})
	}
}
