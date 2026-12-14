//go:build integration

package pipelines_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// The three moves the pipeline run model found outside the tables (specs/pipelinerun): a wait
// that times out, a step that fails while the run is paused, and the retry and replay routes.

func TestWaitTimeoutMovesAreInTheStepTable(t *testing.T) {
	t.Run("FSM-001 a timed out event wait takes its step along an edge of the step table", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, domain.PipelineStep{StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: "go", EventTimeoutSecs: 600})
		before := s.step(t, run.ID, "wait").Status
		require.Equal(t, domain.StepWaiting, before)

		require.Equal(t, 1, s.fire(t, store.TimerEventTimeout))

		after := s.step(t, run.ID, "wait").Status
		assert.Equal(t, domain.StepFailed, after)
		assert.NoError(t, domain.ValidateStepTransition(before, after), "the timeout moves a waiting step to failed")
	})

	t.Run("FSM-001 a timed out approval takes its step along an edge of the step table", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, domain.PipelineStep{
			StepRef: "ok", StepType: domain.PipelineStepTypeApproval,
			ApprovalTimeoutSecs: 600, ApprovalApprovers: []string{"user:reviewer"},
		})
		before := s.step(t, run.ID, "ok").Status
		require.Equal(t, domain.StepWaiting, before)

		require.Positive(t, s.fire(t, store.TimerApprovalTimeout))

		after := s.step(t, run.ID, "ok").Status
		assert.Equal(t, domain.StepFailed, after)
		require.NoError(t, domain.ValidateStepTransition(before, after))
		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
	})
}

func TestStepFailsWhileRunIsPaused(t *testing.T) {
	ctx := context.Background()

	t.Run("FSM-002 a step that fails in a paused run fails the run, which has nothing left to resume", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("work"), jobStep("after", "work"))
		work := s.step(t, run.ID, "work")
		require.NoError(t, s.queries.UpdatePipelineRunStatus(ctx, run.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil))

		require.NoError(t, s.endStep(ctx, work, domain.RunStateFailed, nil))

		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
		assert.Equal(t, domain.StepFailed, s.step(t, run.ID, "work").Status)
		assert.Equal(t, domain.StepCanceled, s.step(t, run.ID, "after").Status)
		finished, err := s.queries.GetPipelineRun(ctx, run.ID)
		require.NoError(t, err)
		assert.NotNil(t, finished.FinishedAt, "a failed run records when it ended")
	})
}

func TestReopenSteps(t *testing.T) {
	ctx := context.Background()

	failedRun := func(t *testing.T, s *timerStack, steps ...domain.PipelineStep) *domain.PipelineRun {
		t.Helper()
		run := s.run(t, steps...)
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "work"), domain.RunStateFailed, nil))
		require.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
		return run
	}

	t.Run("FSM-003 a retry reopens the failed run, resets the step and starts it again", func(t *testing.T) {
		s := newTimerStack(t)
		run := failedRun(t, s, jobStep("work"))
		failed := s.step(t, run.ID, "work")
		require.Equal(t, domain.StepFailed, failed.Status)

		reset, err := s.callback.ReopenSteps(ctx, run.ID, []string{"work"})

		require.NoError(t, err)
		assert.Equal(t, 1, reset)
		assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))
		again := s.step(t, run.ID, "work")
		assert.Equal(t, domain.StepRunning, again.Status)
		assert.NotEqual(t, failed.JobRunID, again.JobRunID, "the step runs on a new job run")
		assert.Equal(t, 2, s.jobRuns(t, again.ID))
		assert.Empty(t, again.Error)

		require.NoError(t, s.endStep(ctx, again, domain.RunStateCompleted, nil))
		assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "work").Status)
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
	})

	t.Run("FSM-003 a step retried in the middle of a pipeline counts its dependents once when it ends", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("first"), jobStep("work", "first"), jobStep("last", "work"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "first"), domain.RunStateCompleted, nil))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "work"), domain.RunStateFailed, nil))
		require.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))

		_, err := s.callback.ReopenSteps(ctx, run.ID, []string{"work"})
		require.NoError(t, err)
		work := s.step(t, run.ID, "work")
		assert.Equal(t, domain.StepRunning, work.Status)
		assert.Equal(t, 1, work.DepsCompleted, "the dependency that stays done is still counted")

		require.NoError(t, s.endStep(ctx, work, domain.RunStateCompleted, nil))

		last := s.step(t, run.ID, "last")
		assert.Equal(t, domain.StepCanceled, last.Status, "the run's failure canceled the dependent: replay the subtree to run it")
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
	})

	t.Run("FSM-004 a replay resets a step and its dependents and runs them in order", func(t *testing.T) {
		s := newTimerStack(t)
		run := failedRun(t, s, jobStep("work"), jobStep("after", "work"))

		reset, err := s.callback.ReopenSteps(ctx, run.ID, []string{"work", "after"})

		require.NoError(t, err)
		assert.Equal(t, 2, reset)
		assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))
		after := s.step(t, run.ID, "after")
		assert.Equal(t, domain.StepWaiting, after.Status, "the dependent waits for the step again")
		assert.Zero(t, after.DepsCompleted)

		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "work"), domain.RunStateCompleted, nil))
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "after").Status)
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "after"), domain.RunStateCompleted, nil))
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
	})

	t.Run("FSM-004 a replay of a completed step takes back what its dependents counted", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("left"), jobStep("right"), jobStep("join", "left", "right"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "left"), domain.RunStateCompleted, nil))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "right"), domain.RunStateFailed, nil))
		require.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))

		_, err := s.callback.ReopenSteps(ctx, run.ID, []string{"left", "right", "join"})
		require.NoError(t, err)

		for _, ref := range []string{"left", "right"} {
			assert.Equal(t, domain.StepRunning, s.step(t, run.ID, ref).Status, ref)
		}
		join := s.step(t, run.ID, "join")
		assert.Equal(t, domain.StepWaiting, join.Status)
		assert.Zero(t, join.DepsCompleted, "the earlier count of left is gone")

		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "left"), domain.RunStateCompleted, nil))
		assert.Equal(t, domain.StepWaiting, s.step(t, run.ID, "join").Status, "one parent of two is not enough")
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "right"), domain.RunStateCompleted, nil))
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "join").Status)
	})

	t.Run("FSM-003 a run that completed is not reopened", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("work"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "work"), domain.RunStateCompleted, nil))
		require.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))

		_, err := s.callback.ReopenSteps(ctx, run.ID, []string{"work"})

		require.ErrorIs(t, err, domain.ErrReopenRefused)
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
		assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "work").Status)
	})

	t.Run("FSM-003 a running step is not reset and the run stays as it was", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("work"))

		_, err := s.callback.ReopenSteps(ctx, run.ID, []string{"work"})

		require.ErrorIs(t, err, domain.ErrReopenRefused)
		assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))
		assert.Equal(t, 1, s.jobRuns(t, s.step(t, run.ID, "work").ID))
	})

	t.Run("FSM-003 a step whose dependents already ran on its result is not retried alone", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("work"), jobStep("after", "work"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "work"), domain.RunStateCompleted, nil))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "after"), domain.RunStateFailed, nil))
		require.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))

		_, err := s.callback.ReopenSteps(ctx, run.ID, []string{"work"})

		require.ErrorIs(t, err, domain.ErrReopenRefused)
		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID), "a refusal leaves the run failed")
		assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "work").Status)
	})

	t.Run("FSM-003 a step behind a dependency that did not finish is refused", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("first"), jobStep("work", "first"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "first"), domain.RunStateFailed, nil))
		require.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))

		_, err := s.callback.ReopenSteps(ctx, run.ID, []string{"work"})

		require.ErrorIs(t, err, domain.ErrReopenRefused)
		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
	})

	t.Run("FSM-003 a wait step is not reopened", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, domain.PipelineStep{StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: "go", EventTimeoutSecs: 600})
		require.Equal(t, 1, s.fire(t, store.TimerEventTimeout))
		require.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))

		_, err := s.callback.ReopenSteps(ctx, run.ID, []string{"wait"})

		require.ErrorIs(t, err, domain.ErrReopenRefused)
		assert.Equal(t, domain.StepFailed, s.step(t, run.ID, "wait").Status)
	})
}
