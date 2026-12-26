//go:build integration

package pipelines_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// undoable is a job step with an undo job of its own.
func (s *timerStack) undoable(t *testing.T, ref string, dependsOn ...string) domain.PipelineStep {
	t.Helper()
	step := jobStep(ref, dependsOn...)
	step.CompensationJobID = testutil.MustCreateJob(t, context.Background(), s.queries, &testutil.JobOpts{ProjectID: &s.project}).ID
	return step
}

// begin gives a queued job run to a worker, with a lease that long.
func (s *timerStack) begin(t *testing.T, jobRunID string, lease time.Duration) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, s.queries.UpdateRunStatus(ctx, jobRunID, domain.RunStateQueued, domain.RunStateRunning,
		map[string]any{"started_at": time.Now()}))
	tag, err := s.db.Pool.Exec(ctx,
		`UPDATE run_attempts SET lease_duration = $2, heartbeat_at = now() WHERE run_id = $1 AND outcome IS NULL`, jobRunID, lease)
	require.NoError(t, err)
	require.EqualValues(t, 1, tag.RowsAffected())
}

// answer ends a running job run in the database and then reports its end, as a worker does.
func (s *timerStack) answer(t *testing.T, jobRunID string, state domain.RunStateName, result string) {
	t.Helper()
	ctx := context.Background()
	fields := map[string]any{"finished_at": time.Now()}
	if result != "" {
		fields["result"] = json.RawMessage(result)
	}
	if state == domain.RunStateFailed {
		fields["error"], fields["failure_reason"] = "the job said no", domain.FailureReasonJobError
	}
	require.NoError(t, s.queries.UpdateRunStatus(ctx, jobRunID, domain.RunStateRunning, state, fields))
	run, err := s.queries.GetRun(ctx, jobRunID)
	require.NoError(t, err)
	require.NoError(t, s.callback.OnJobRunTerminal(ctx, run))
}

// finish runs the job of a step from its claim to its end.
func (s *timerStack) finish(t *testing.T, pipelineRunID, ref string, state domain.RunStateName, result string) {
	t.Helper()
	jobRunID := s.step(t, pipelineRunID, ref).JobRunID
	require.NotEmpty(t, jobRunID, ref)
	s.begin(t, jobRunID, time.Minute)
	s.answer(t, jobRunID, state, result)
}

// undoStepsOf is the saved plan of an undo, in its order.
func (s *timerStack) undoStepsOf(t *testing.T, pipelineRunID string) []domain.CompensationRun {
	t.Helper()
	steps, err := s.queries.ListUndoSteps(context.Background(), projectScope(t, s.project), pipelineRunID)
	require.NoError(t, err)
	return steps
}

// undoStatuses is the state of every undo step by its ref.
func (s *timerStack) undoStatuses(t *testing.T, pipelineRunID string) map[string]string {
	t.Helper()
	return lo.SliceToMap(s.undoStepsOf(t, pipelineRunID), func(step domain.CompensationRun) (string, string) {
		return step.StepRef, step.Status
	})
}

// finishUndo runs the undo job of one step to its end and lets the undo see it.
func (s *timerStack) finishUndo(t *testing.T, pipelineRunID, ref string, state domain.RunStateName) {
	t.Helper()
	step, ok := lo.Find(s.undoStepsOf(t, pipelineRunID), func(step domain.CompensationRun) bool { return step.StepRef == ref })
	require.True(t, ok, "step %s is in the plan", ref)
	require.Equal(t, domain.CompensationRunning, step.Status, "the undo of %s has its turn", ref)
	s.begin(t, step.JobRunID, time.Minute)
	s.answer(t, step.JobRunID, state, "")
	require.Equal(t, 1, s.due(t), "the end of an undo job makes the undo due")
}

// due fires the timers that are due now and returns how many there were.
func (s *timerStack) due(t *testing.T) int {
	t.Helper()
	ctx := context.Background()
	taken, err := s.driver.FireDue(ctx)
	require.NoError(t, err)
	var failure string
	require.NoError(t, s.db.Pool.QueryRow(ctx,
		`SELECT COALESCE(max(last_error), '') FROM timers WHERE project_id = $1 AND kind = 'undo'`, s.project).Scan(&failure))
	require.Empty(t, failure, "the undo moved on")
	return taken
}

func (s *timerStack) undoState(t *testing.T, pipelineRunID string) domain.UndoState {
	t.Helper()
	return s.load(t, pipelineRunID).UndoState
}

func (s *timerStack) load(t *testing.T, pipelineRunID string) *domain.PipelineRun {
	t.Helper()
	run, err := s.queries.GetPipelineRun(context.Background(), pipelineRunID)
	require.NoError(t, err)
	return run
}

// undoJobRuns counts the job runs that undo the step.
func (s *timerStack) undoJobRuns(t *testing.T, step domain.CompensationRun) int {
	t.Helper()
	var n int
	require.NoError(t, s.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM runs WHERE definition_id = $1 AND project_id = $2`, step.CompensationJobID, s.project).Scan(&n))
	return n
}

func TestConform_UndoRunsInReverse(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-160 E2E-027 a failure undoes the completed steps in reverse and the run stays failed", func(t *testing.T) {
		s := newTimerStack(t)
		s.undoOnFailure = true
		run := s.run(t, s.undoable(t, "a"), s.undoable(t, "b", "a"), s.undoable(t, "c", "b"), s.undoable(t, "d", "c"))
		s.finish(t, run.ID, "a", domain.RunStateCompleted, `{"charge":"ch_1"}`)
		s.finish(t, run.ID, "b", domain.RunStateCompleted, `{"parcel":2}`)
		s.finish(t, run.ID, "c", domain.RunStateFailed, "")

		failed := s.load(t, run.ID)
		require.Equal(t, domain.WfStatusFailed, failed.Status)
		require.Equal(t, domain.UndoRunning, failed.UndoState)
		require.Equal(t, 1, s.due(t))

		steps := s.undoStepsOf(t, run.ID)
		require.Equal(t, []string{"b", "a"}, lo.Map(steps, func(step domain.CompensationRun, _ int) string { return step.StepRef }),
			"the step that failed and the one that never ran are not undone")
		require.Equal(t, map[string]string{"b": domain.CompensationRunning, "a": domain.CompensationPending}, s.undoStatuses(t, run.ID))
		undo, err := s.queries.GetRun(ctx, steps[0].JobRunID)
		require.NoError(t, err)
		assert.Contains(t, string(undo.Payload), `"parcel"`)

		s.finishUndo(t, run.ID, "b", domain.RunStateCompleted)
		require.Equal(t, map[string]string{"b": domain.CompensationCompleted, "a": domain.CompensationRunning}, s.undoStatuses(t, run.ID))
		s.finishUndo(t, run.ID, "a", domain.RunStateCompleted)

		ended := s.load(t, run.ID)
		assert.Equal(t, domain.WfStatusFailed, ended.Status, "the undo does not move the run")
		assert.Equal(t, domain.UndoDone, ended.UndoState)
		assert.Equal(t, failed.FinishedAt, ended.FinishedAt)
		assert.Empty(t, s.timers(t)[store.TimerUndo])
	})

	t.Run("PIPE-160 a failure without undo_on_failure leaves the undo to a request", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, s.undoable(t, "a"), s.undoable(t, "b", "a"))
		s.finish(t, run.ID, "a", domain.RunStateCompleted, `{}`)
		s.finish(t, run.ID, "b", domain.RunStateFailed, "")
		require.Equal(t, domain.UndoNone, s.undoState(t, run.ID))
		require.Empty(t, s.timers(t)[store.TimerUndo])

		asked, err := s.callback.UndoPipelineRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.UndoRunning, asked.UndoState)
		_, err = s.callback.UndoPipelineRun(ctx, run.ID)
		require.ErrorIs(t, err, domain.ErrUndoRefused, "a second request starts nothing")

		require.Equal(t, 1, s.due(t))
		s.finishUndo(t, run.ID, "a", domain.RunStateCompleted)
		assert.Equal(t, domain.UndoDone, s.undoState(t, run.ID))
		_, err = s.callback.UndoPipelineRun(ctx, run.ID)
		require.ErrorIs(t, err, domain.ErrUndoRefused, "an undo that ended is not repeated")
	})

	t.Run("PIPE-161 the undo of a step that fails does not stop the rest and the undo ends failed", func(t *testing.T) {
		s := newTimerStack(t)
		s.undoOnFailure = true
		run := s.run(t, s.undoable(t, "a"), s.undoable(t, "b", "a"), jobStep("c", "b"))
		s.finish(t, run.ID, "a", domain.RunStateCompleted, `{}`)
		s.finish(t, run.ID, "b", domain.RunStateCompleted, `{}`)
		s.finish(t, run.ID, "c", domain.RunStateFailed, "")
		require.Equal(t, 1, s.due(t))

		s.finishUndo(t, run.ID, "b", domain.RunStateFailed)
		require.Equal(t, domain.UndoRunning, s.undoState(t, run.ID))
		s.finishUndo(t, run.ID, "a", domain.RunStateCompleted)

		steps := s.undoStepsOf(t, run.ID)
		assert.Equal(t, domain.CompensationFailed, steps[0].Status)
		assert.Equal(t, "the job said no", steps[0].Error)
		assert.Equal(t, domain.CompensationCompleted, steps[1].Status)
		ended := s.load(t, run.ID)
		assert.Equal(t, domain.UndoFailed, ended.UndoState)
		assert.Equal(t, domain.WfStatusFailed, ended.Status)
	})

	t.Run("PIPE-153 both branches of a diamond are undone before its root", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, s.undoable(t, "root"), s.undoable(t, "left", "root"), s.undoable(t, "right", "root"), jobStep("end", "left", "right"))
		for _, ref := range []string{"root", "left", "right"} {
			s.finish(t, run.ID, ref, domain.RunStateCompleted, `{}`)
		}
		s.finish(t, run.ID, "end", domain.RunStateFailed, "")
		_, err := s.callback.UndoPipelineRun(ctx, run.ID)
		require.NoError(t, err)
		require.Equal(t, 1, s.due(t))
		require.Equal(t, map[string]string{
			"left": domain.CompensationRunning, "right": domain.CompensationRunning, "root": domain.CompensationPending,
		}, s.undoStatuses(t, run.ID))

		s.finishUndo(t, run.ID, "left", domain.RunStateCompleted)
		require.Equal(t, domain.CompensationPending, s.undoStatuses(t, run.ID)["root"])
		s.finishUndo(t, run.ID, "right", domain.RunStateCompleted)
		require.Equal(t, domain.CompensationRunning, s.undoStatuses(t, run.ID)["root"])
		s.finishUndo(t, run.ID, "root", domain.RunStateCompleted)
		assert.Equal(t, domain.UndoDone, s.undoState(t, run.ID))
	})

	t.Run("PIPE-162 firing the undo again starts no second job of a step", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, s.undoable(t, "a"), jobStep("b", "a"))
		s.finish(t, run.ID, "a", domain.RunStateCompleted, `{}`)
		s.finish(t, run.ID, "b", domain.RunStateFailed, "")
		_, err := s.callback.UndoPipelineRun(ctx, run.ID)
		require.NoError(t, err)
		for range 3 {
			require.Equal(t, 1, s.fire(t, store.TimerUndo))
		}
		steps := s.undoStepsOf(t, run.ID)
		require.Len(t, steps, 1)
		assert.Equal(t, 1, s.undoJobRuns(t, steps[0]))
	})

	t.Run("PIPE-161 an undo step whose job is gone fails and the others still run", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, s.undoable(t, "a"), s.undoable(t, "b", "a"), jobStep("c", "b"))
		s.finish(t, run.ID, "a", domain.RunStateCompleted, `{}`)
		s.finish(t, run.ID, "b", domain.RunStateCompleted, `{}`)
		s.finish(t, run.ID, "c", domain.RunStateFailed, "")
		_, err := s.callback.UndoPipelineRun(ctx, run.ID)
		require.NoError(t, err)
		require.Equal(t, 1, s.due(t))
		steps := s.undoStepsOf(t, run.ID)
		_, err = s.db.Pool.Exec(ctx, `DELETE FROM runs WHERE id = $1`, steps[0].JobRunID)
		require.NoError(t, err)

		require.Equal(t, 1, s.fire(t, store.TimerUndo))
		require.Equal(t, map[string]string{"b": domain.CompensationFailed, "a": domain.CompensationRunning}, s.undoStatuses(t, run.ID))
		s.finishUndo(t, run.ID, "a", domain.RunStateCompleted)
		assert.Equal(t, domain.UndoFailed, s.undoState(t, run.ID))
	})
}

// TestConform_UndoWaitsForSteps holds the undo to rules 1 to 3 of specs/undo: its plan is made once no step
// works any more, and it includes a step that started and never answered.
func TestConform_UndoWaitsForSteps(t *testing.T) {
	ctx := context.Background()

	// canceledMidStep is a canceled run whose step b is in the hands of a worker.
	canceledMidStep := func(t *testing.T, s *timerStack) (run *domain.PipelineRun, jobRunID string) {
		t.Helper()
		run = s.run(t, s.undoable(t, "a"), s.undoable(t, "b", "a"), s.undoable(t, "c", "b"))
		s.finish(t, run.ID, "a", domain.RunStateCompleted, `{}`)
		jobRunID = s.step(t, run.ID, "b").JobRunID
		s.begin(t, jobRunID, time.Hour)
		_, err := s.cancelRuns(ctx, run.ID)
		require.NoError(t, err)
		require.Equal(t, domain.WfStatusCanceled, s.status(t, run.ID))
		require.Equal(t, domain.UndoRunning, s.undoState(t, run.ID), "a cancel starts the undo by itself")
		require.Equal(t, 1, s.due(t))
		require.Empty(t, s.undoStepsOf(t, run.ID), "no plan is made while a worker may still work")
		return run, jobRunID
	}

	for _, tc := range []struct {
		name   string
		late   string
		undone []string
	}{
		{"a late result puts its step in the plan", `{"status":"completed","result":{"charge":"ch_9"}}`, []string{"b", "a"}},
		{"a late failure leaves its step out of the plan", `{"status":"failed"}`, []string{"a"}},
	} {
		t.Run("PIPE-133 PIPE-160 "+tc.name, func(t *testing.T) {
			s := newTimerStack(t)
			run, jobRunID := canceledMidStep(t, s)
			kept, err := s.queries.RecordLateRunResult(ctx, projectScope(t, s.project), jobRunID, 1, json.RawMessage(tc.late))
			require.NoError(t, err)
			require.True(t, kept)

			require.Equal(t, 1, s.fire(t, store.TimerUndo))
			steps := s.undoStepsOf(t, run.ID)
			require.Equal(t, tc.undone, lo.Map(steps, func(step domain.CompensationRun, _ int) string { return step.StepRef }))
			if len(tc.undone) == 2 {
				assert.Contains(t, string(steps[0].Input), "ch_9")
			}
			assert.Equal(t, domain.WfStatusCanceled, s.status(t, run.ID))
		})
	}

	t.Run("PIPE-160 a step that never answered is undone once its lease is over", func(t *testing.T) {
		s := newTimerStack(t)
		run, jobRunID := canceledMidStep(t, s)
		due := s.timers(t)[store.TimerUndo]
		require.Len(t, due, 1)
		assert.InDelta(t, 5, due[0], 3, "the undo looks again by itself")

		_, err := s.db.Pool.Exec(ctx, `UPDATE run_attempts SET heartbeat_at = now() - interval '2 hours' WHERE run_id = $1`, jobRunID)
		require.NoError(t, err)
		require.Equal(t, 1, s.fire(t, store.TimerUndo))

		steps := s.undoStepsOf(t, run.ID)
		require.Equal(t, []string{"b", "a"}, lo.Map(steps, func(step domain.CompensationRun, _ int) string { return step.StepRef }))
		var input struct {
			Output json.RawMessage `json:"original_step_output"`
		}
		require.NoError(t, json.Unmarshal(steps[0].Input, &input))
		assert.Equal(t, "null", string(input.Output), "no output is known")
	})

	t.Run("PIPE-160 a failure lets the steps that still work end before the plan", func(t *testing.T) {
		s := newTimerStack(t)
		s.undoOnFailure = true
		run := s.run(t, s.undoable(t, "slow"), jobStep("bad"))
		slow := s.step(t, run.ID, "slow").JobRunID
		s.begin(t, slow, time.Hour)
		s.finish(t, run.ID, "bad", domain.RunStateFailed, "")
		require.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
		require.Equal(t, domain.UndoRunning, s.undoState(t, run.ID))
		require.Equal(t, 1, s.due(t))
		require.Empty(t, s.undoStepsOf(t, run.ID))

		if s.runState(t, slow) == domain.RunStateRunning {
			s.answer(t, slow, domain.RunStateCompleted, `{"n":1}`)
		} else {
			_, err := s.queries.RecordLateRunResult(ctx, projectScope(t, s.project), slow, 1, json.RawMessage(`{"status":"completed","result":{"n":1}}`))
			require.NoError(t, err)
		}
		require.Equal(t, 1, s.fire(t, store.TimerUndo))
		assert.Equal(t, map[string]string{"slow": domain.CompensationRunning}, s.undoStatuses(t, run.ID))
	})

	t.Run("PIPE-133 a canceled run with nothing to undo has no undo", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("a"))
		_, err := s.cancelRuns(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.UndoNone, s.undoState(t, run.ID))
		assert.Empty(t, s.timers(t)[store.TimerUndo])
	})

	t.Run("PIPE-162 a cancel during an undo changes nothing in it", func(t *testing.T) {
		s := newTimerStack(t)
		s.undoOnFailure = true
		run := s.run(t, s.undoable(t, "a"), jobStep("b", "a"))
		s.finish(t, run.ID, "a", domain.RunStateCompleted, `{}`)
		s.finish(t, run.ID, "b", domain.RunStateFailed, "")
		require.Equal(t, 1, s.due(t))
		before := s.undoStepsOf(t, run.ID)

		ended, err := s.cancelRuns(ctx, run.ID)
		require.NoError(t, err)
		assert.Empty(t, ended)
		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
		assert.Equal(t, before, s.undoStepsOf(t, run.ID))
		s.finishUndo(t, run.ID, "a", domain.RunStateCompleted)
		assert.Equal(t, domain.UndoDone, s.undoState(t, run.ID))
	})

	t.Run("PIPE-160 a parent waits until its canceled child run is undone", func(t *testing.T) {
		s := newTimerStack(t)
		inner := s.run(t, s.undoable(t, "work"), jobStep("after", "work"))
		parent := s.run(t, s.undoable(t, "first"), domain.PipelineStep{
			StepRef: "sub", StepType: domain.PipelineStepTypeSubPipeline, SubPipelineID: inner.PipelineID, DependsOn: []string{"first"},
		})
		s.finish(t, parent.ID, "first", domain.RunStateCompleted, `{}`)
		child := s.childOf(t, parent.ID)
		s.finish(t, child.ID, "work", domain.RunStateCompleted, `{}`)
		_, err := s.cancelRuns(ctx, parent.ID)
		require.NoError(t, err)
		require.Equal(t, domain.UndoRunning, s.undoState(t, child.ID))

		require.Equal(t, 2, s.due(t))
		require.Empty(t, s.undoStepsOf(t, parent.ID), "the parent waits for its child")
		s.finishUndo(t, child.ID, "work", domain.RunStateCompleted)
		require.Equal(t, domain.UndoDone, s.undoState(t, child.ID))

		require.Equal(t, 1, s.due(t), "the end of the child's undo wakes the parent's")
		s.finishUndo(t, parent.ID, "first", domain.RunStateCompleted)
		assert.Equal(t, domain.UndoDone, s.undoState(t, parent.ID))
	})
}

// TestConform_UndoAndRetry holds a retry to rule 6 of specs/undo: it waits for the end of the undo.
func TestConform_UndoAndRetry(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-137 a retry waits for the undo and then runs the undone steps again", func(t *testing.T) {
		s := newTimerStack(t)
		s.undoOnFailure = true
		run := s.run(t, jobStep("plain"), s.undoable(t, "a", "plain"), jobStep("b", "a"))
		s.finish(t, run.ID, "plain", domain.RunStateCompleted, `{"n":1}`)
		s.finish(t, run.ID, "a", domain.RunStateCompleted, `{"n":2}`)
		s.finish(t, run.ID, "b", domain.RunStateFailed, "")
		require.Equal(t, 1, s.due(t))

		retry, err := s.engine.RetryPipelineRun(ctx, run.ID)
		require.NoError(t, err)
		held := s.load(t, retry.ID)
		assert.Nil(t, held.StartedAt)
		assert.Equal(t, run.ID, held.WaitsForUndoOf)
		require.Zero(t, s.jobRuns(t, s.step(t, retry.ID, "a").ID), "nothing of the retry runs beside the undo")

		s.finishUndo(t, run.ID, "a", domain.RunStateCompleted)
		started := s.load(t, retry.ID)
		assert.NotNil(t, started.StartedAt)
		assert.Equal(t, domain.StepCompleted, s.step(t, retry.ID, "plain").Status)
		a := s.step(t, retry.ID, "a")
		assert.Equal(t, domain.StepRunning, a.Status)
		assert.Equal(t, 1, s.jobRuns(t, a.ID))
		s.finish(t, retry.ID, "a", domain.RunStateCompleted, `{}`)
		s.finish(t, retry.ID, "b", domain.RunStateCompleted, `{}`)
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, retry.ID))
		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
	})

	t.Run("PIPE-137 a held retry that is canceled never starts", func(t *testing.T) {
		s := newTimerStack(t)
		s.undoOnFailure = true
		run := s.run(t, s.undoable(t, "a"), jobStep("b", "a"))
		s.finish(t, run.ID, "a", domain.RunStateCompleted, `{}`)
		s.finish(t, run.ID, "b", domain.RunStateFailed, "")
		require.Equal(t, 1, s.due(t))
		retry, err := s.engine.RetryPipelineRun(ctx, run.ID)
		require.NoError(t, err)
		_, err = s.cancelRuns(ctx, retry.ID)
		require.NoError(t, err)

		s.finishUndo(t, run.ID, "a", domain.RunStateCompleted)
		assert.Equal(t, domain.UndoDone, s.undoState(t, run.ID))
		canceled := s.load(t, retry.ID)
		assert.Equal(t, domain.WfStatusCanceled, canceled.Status)
		assert.Equal(t, domain.UndoNone, canceled.UndoState, "it did no work to undo")
		assert.Zero(t, s.jobRuns(t, s.step(t, retry.ID, "a").ID))
	})

	t.Run("PIPE-158 a run that was retried is not undone", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, s.undoable(t, "a"), jobStep("b", "a"))
		s.finish(t, run.ID, "a", domain.RunStateCompleted, `{}`)
		s.finish(t, run.ID, "b", domain.RunStateFailed, "")
		_, err := s.engine.RetryPipelineRun(ctx, run.ID)
		require.NoError(t, err)

		_, err = s.callback.UndoPipelineRun(ctx, run.ID)
		require.ErrorIs(t, err, domain.ErrUndoRefused)
		assert.Equal(t, domain.UndoNone, s.undoState(t, run.ID))
	})
}
