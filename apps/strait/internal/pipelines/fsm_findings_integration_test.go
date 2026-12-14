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

// Two of the moves the pipeline run model found outside the tables (specs/pipelinerun): a wait that
// times out, and a step that fails while the run is paused. The third, the retry and replay routes, is
// in controls_integration_test.go.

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
