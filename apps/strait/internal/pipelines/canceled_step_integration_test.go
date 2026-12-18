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
)

// settle fires every due timer of a step transition until none is left to try.
func (s *timerStack) settle(t *testing.T) {
	t.Helper()
	for range 15 {
		if s.fire(t, store.TimerStepAdvance) == 0 {
			return
		}
	}
}

// completeAndReport completes the job run of a step and reports it, as the executor does, and lets every retry of the
// transition run. The report may fail: what it leaves behind is for the caller to check.
func (s *timerStack) completeAndReport(t *testing.T, runID, ref string) {
	t.Helper()
	ctx := context.Background()
	jobRun := s.step(t, runID, ref).JobRunID
	s.begin(t, jobRun, time.Minute)
	require.NoError(t, s.queries.UpdateRunStatus(ctx, jobRun, domain.RunStateRunning, domain.RunStateCompleted,
		map[string]any{"result": json.RawMessage(`{"ok":true}`)}))
	ended, err := s.queries.GetRun(ctx, jobRun)
	require.NoError(t, err)
	if err := s.callback.OnJobRunTerminal(ctx, ended); err != nil {
		t.Logf("report of step %s: %v", ref, err)
	}
	s.settle(t)
}

// cancelJobOf cancels the job run of a step by itself, as POST /v1/runs/{id}/cancel does.
func (s *timerStack) cancelJobOf(t *testing.T, runID, ref string) {
	t.Helper()
	_, err := s.callback.CancelJobRuns(context.Background(), projectScope(t, s.project),
		[]string{s.step(t, runID, ref).JobRunID}, time.Now(), "stop")
	require.NoError(t, err)
	s.settle(t)
	require.Equal(t, domain.StepCanceled, s.step(t, runID, ref).Status)
}

// withPolicy is a job step with a failure policy.
func withPolicy(ref string, policy domain.FailurePolicy, deps ...string) domain.PipelineStep {
	step := jobStep(ref, deps...)
	step.OnFailure = policy
	return step
}

// PIPE-300: a canceled job run ends its step canceled, and the failure policy of the step says how the run goes on, as
// for a failed step. Without a policy the run ends failed, and it never ends completed against the policy of a step.
func TestConform_PIPE300_ACanceledStepTakesItsFailurePolicy(t *testing.T) {
	ctx := context.Background()
	t.Run("PIPE-300 the run fails and the step after it does not wait for ever", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("work"), jobStep("next", "work"))
		s.cancelJobOf(t, run.ID, "work")
		assert.Equal(t, domain.StepCanceled, s.step(t, run.ID, "next").Status)
		ended, err := s.queries.GetPipelineRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.WfStatusFailed, ended.Status)
		assert.Equal(t, domain.FailureReasonJobError, ended.FailureReason)
		assert.Equal(t, "step work was canceled", ended.Error)
	})
	t.Run("PIPE-300 the run fails when its last step is canceled", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("only"))
		s.cancelJobOf(t, run.ID, "only")
		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
	})
	t.Run("PIPE-300 continue starts the step after it", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, withPolicy("work", domain.Continue), jobStep("next", "work"))
		s.cancelJobOf(t, run.ID, "work")
		require.Equal(t, domain.StepRunning, s.step(t, run.ID, "next").Status)
		s.completeAndReport(t, run.ID, "next")
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
	})
	t.Run("PIPE-300 skip_dependents skips the steps after it and lets the others end", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, withPolicy("work", domain.SkipDependents), jobStep("next", "work"), jobStep("other"))
		s.cancelJobOf(t, run.ID, "work")
		assert.Equal(t, domain.StepSkipped, s.step(t, run.ID, "next").Status)
		require.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))
		s.completeAndReport(t, run.ID, "other")
		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
	})
	t.Run("PIPE-300 a condition reads the step as canceled", func(t *testing.T) {
		s := newTimerStack(t)
		cleanUp := jobStep("clean-up", "work")
		cleanUp.Condition = json.RawMessage(`{"type":"step_status","step_ref":"work","status":"canceled"}`)
		run := s.run(t, withPolicy("work", domain.Continue), cleanUp)
		s.cancelJobOf(t, run.ID, "work")
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "clean-up").Status)
	})
	t.Run("PIPE-300 a cancel of several job runs at once ends each run by its policies", func(t *testing.T) {
		s := newTimerStack(t)
		failing, going := s.run(t, jobStep("a"), jobStep("b")), s.run(t, withPolicy("a", domain.Continue), withPolicy("b", domain.Continue))
		var ids []string
		for _, run := range []string{failing.ID, going.ID} {
			ids = append(ids, s.step(t, run, "a").JobRunID, s.step(t, run, "b").JobRunID)
		}
		_, err := s.callback.CancelJobRuns(ctx, projectScope(t, s.project), ids, time.Now(), "stop")
		require.NoError(t, err)
		s.settle(t)
		assert.Equal(t, domain.WfStatusFailed, s.status(t, failing.ID))
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, going.ID))
	})
}

// PIPE-301: a child pipeline whose work was canceled fails the step of its parent, and the step after it does not start.
func TestConform_PIPE301_AChildWhoseWorkWasCanceledFailsItsParentStep(t *testing.T) {
	s := newTimerStack(t)
	child := s.define(t, jobStep("charge"))
	parent := s.run(t, domain.PipelineStep{StepRef: "call", StepType: domain.PipelineStepTypeSubPipeline, SubPipelineID: child},
		jobStep("ship", "call"))
	childRun := s.childOf(t, parent.ID).ID
	s.cancelJobOf(t, childRun, "charge")
	assert.Equal(t, domain.WfStatusFailed, s.status(t, childRun))
	assert.Equal(t, domain.StepFailed, s.step(t, parent.ID, "call").Status)
	assert.Equal(t, domain.StepCanceled, s.step(t, parent.ID, "ship").Status, "the step after the canceled work")
	assert.Equal(t, domain.WfStatusFailed, s.status(t, parent.ID))
}

// PIPE-302: a join of a skipped, a failed and a canceled step starts once, after the last of them, in any order.
func TestConform_PIPE302_AJoinStartsOnceAfterEveryKindOfEnd(t *testing.T) {
	for _, order := range [][]string{{"failed", "canceled"}, {"canceled", "failed"}} {
		t.Run("PIPE-302 "+order[0]+" first", func(t *testing.T) {
			s := newTimerStack(t)
			off := jobStep("skipped", "gate")
			off.Condition = json.RawMessage(`{"type":"step_status","step_ref":"gate","status":"failed"}`)
			run := s.run(t, jobStep("gate"), off, withPolicy("failed", domain.Continue), withPolicy("canceled", domain.Continue),
				jobStep("join", "skipped", "failed", "canceled"))
			s.completeAndReport(t, run.ID, "gate")
			require.Equal(t, domain.StepSkipped, s.step(t, run.ID, "skipped").Status)
			for _, ref := range order {
				require.Equal(t, domain.StepWaiting, s.step(t, run.ID, "join").Status, "the join started before %s ended", ref)
				if ref == "canceled" {
					s.cancelJobOf(t, run.ID, ref)
				} else {
					s.finish(t, run.ID, ref, domain.RunStateFailed, "")
				}
			}
			require.Equal(t, domain.StepRunning, s.step(t, run.ID, "join").Status)
			s.completeAndReport(t, run.ID, "join")
			assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
		})
	}
}
