//go:build integration

package pipelines_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// neverAfter makes a step depend on a condition that is false when it is first
// looked at: it asks for the step itself to have failed.
func neverAfter(step domain.PipelineStep) domain.PipelineStep {
	step.Condition = json.RawMessage(fmt.Sprintf(`{"type":"step_status","step_ref":%q,"status":"failed"}`, step.StepRef))
	return step
}

func TestConform_FirstStepsAreStartedLikeLaterOnes(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-221 a first step whose condition is false is skipped and its dependents run", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, neverAfter(jobStep("gate")), jobStep("next", "gate"))

		gate := s.step(t, run.ID, "gate")
		assert.Equal(t, domain.StepSkipped, gate.Status)
		assert.Zero(t, s.jobRuns(t, gate.ID))
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "next").Status)
		assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))
	})

	t.Run("PIPE-222 a run whose first steps are all skipped completes at its trigger", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, neverAfter(jobStep("gate")), neverAfter(jobStep("other")))

		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
	})

	t.Run("PIPE-223 first steps are held to the resource class quota", func(t *testing.T) {
		s := newTimerStack(t)
		steps := make([]domain.PipelineStep, 6)
		for i := range steps {
			steps[i] = jobStep(fmt.Sprintf("large-%d", i))
			steps[i].ResourceClass = "large"
		}
		run := s.run(t, steps...)

		for i := range 5 {
			assert.Equal(t, domain.StepRunning, s.step(t, run.ID, steps[i].StepRef).Status, steps[i].StepRef)
		}
		held := s.step(t, run.ID, "large-5")
		assert.Equal(t, domain.StepWaiting, held.Status)
		assert.Zero(t, s.jobRuns(t, held.ID))

		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "large-0"), domain.RunStateCompleted, nil))
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "large-5").Status)
	})

	t.Run("PIPE-224 a child run skipped whole completes the step that started it", func(t *testing.T) {
		s := newTimerStack(t)
		child := s.run(t, neverAfter(jobStep("gate")))
		run := s.run(t,
			jobStep("a-job"),
			domain.PipelineStep{StepRef: "b-sub", StepType: domain.PipelineStepTypeSubPipeline, SubPipelineID: child.PipelineID},
			jobStep("c-job"),
			jobStep("after", "b-sub"),
		)

		assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "b-sub").Status)
		for _, ref := range []string{"a-job", "c-job", "after"} {
			step := s.step(t, run.ID, ref)
			assert.Equal(t, domain.StepRunning, step.Status, ref)
			assert.Equal(t, 1, s.jobRuns(t, step.ID), ref)
		}
		assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))
	})

	t.Run("PIPE-225 a retry holds its first steps to their concurrency key", func(t *testing.T) {
		s := newTimerStack(t)
		first, second := jobStep("first"), jobStep("second")
		first.ConcurrencyKey, second.ConcurrencyKey = "one", "one"
		original := s.run(t, first, second)
		require.NoError(t, s.endStep(ctx, s.step(t, original.ID, "first"), domain.RunStateFailed, nil))
		require.Equal(t, domain.WfStatusFailed, s.status(t, original.ID))

		retry, err := s.engine.RetryPipelineRun(ctx, original.ID)
		require.NoError(t, err)

		assert.Equal(t, domain.StepRunning, s.step(t, retry.ID, "first").Status)
		held := s.step(t, retry.ID, "second")
		assert.Equal(t, domain.StepWaiting, held.Status)
		assert.Zero(t, s.jobRuns(t, held.ID))
	})
}
