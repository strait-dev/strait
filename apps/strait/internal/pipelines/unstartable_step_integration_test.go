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

// childStep is a step that runs the pipeline child.
func childStep(ref, child string, deps ...string) domain.PipelineStep {
	return domain.PipelineStep{StepRef: ref, StepType: domain.PipelineStepTypeSubPipeline, SubPipelineID: child, DependsOn: deps}
}

// set changes a column of a pipeline in place.
func (s *timerStack) set(t *testing.T, pipelineID, assignment string) {
	t.Helper()
	_, err := s.db.Pool.Exec(context.Background(), `UPDATE pipelines SET `+assignment+` WHERE id = $1`, pipelineID)
	require.NoError(t, err)
}

// assertBadStepFails completes the step "first" and checks that the step "bad" after it, which cannot start, fails by
// itself with a text that says why: the result of "first" is kept, the run ends and nobody has to replay anything.
func assertBadStepFails(t *testing.T, s *timerStack, runID, why string) {
	t.Helper()
	s.completeAndReport(t, runID, "first")
	assert.Equal(t, domain.StepCompleted, s.step(t, runID, "first").Status, "the result of the first step")
	bad := s.step(t, runID, "bad")
	assert.Equal(t, domain.StepFailed, bad.Status)
	assert.Contains(t, bad.Error, why)
	assert.NotNil(t, bad.FinishedAt)
	assert.Equal(t, domain.WfStatusFailed, s.status(t, runID))
	assert.Empty(t, s.deadLetters(t))
}

// PIPE-303: a step that its definition or its data keeps from starting fails with a text that says why.
func TestConform_PIPE303_AStepThatCannotStartFails(t *testing.T) {
	ctx := context.Background()
	t.Run("PIPE-103 an event key that renders empty", func(t *testing.T) {
		s := newTimerStack(t)
		id := s.define(t, jobStep("first"), waitStep("bad", "{{order_id}}", "first"))
		run, err := s.engine.TriggerPipeline(ctx, id, s.project, json.RawMessage(`{"order_id":""}`), domain.TriggerManual, nil, nil)
		require.NoError(t, err)
		assertBadStepFails(t, s, run.ID, "event_key is empty")
	})
	t.Run("PIPE-144 a child pipeline that is disabled", func(t *testing.T) {
		s := newTimerStack(t)
		child := s.define(t, jobStep("c"))
		run := s.run(t, jobStep("first"), childStep("bad", child, "first"))
		s.set(t, child, "enabled = false")
		assertBadStepFails(t, s, run.ID, "pipeline is disabled")
	})
	t.Run("PIPE-143 a child pipeline nested too deep", func(t *testing.T) {
		s := newTimerStack(t)
		deep := childStep("bad", s.define(t, jobStep("c")), "first")
		deep.MaxNestingDepth = 1
		parent := s.run(t, childStep("call", s.define(t, jobStep("first"), deep)))
		assertBadStepFails(t, s, s.childOf(t, parent.ID).ID, "nesting depth")
		assert.Equal(t, domain.StepFailed, s.step(t, parent.ID, "call").Status, "the step that waits for the child")
		assert.Equal(t, domain.WfStatusFailed, s.status(t, parent.ID))
	})
	t.Run("PIPE-303 a condition with no answer, saved before it was refused", func(t *testing.T) {
		s := newTimerStack(t)
		bad := jobStep("bad", "first")
		bad.Condition = json.RawMessage(`{"type":"gt","left":{"step_ref":"first"},"right":1}`)
		assertBadStepFails(t, s, s.run(t, jobStep("first"), bad).ID, "numeric")
	})
}

// PIPE-304: the failure policy of a step that cannot start applies, for a first step too. A trigger makes the run.
func TestConform_PIPE304_AStepThatCannotStartTakesItsFailurePolicy(t *testing.T) {
	bad := func(policy domain.FailurePolicy) domain.PipelineStep {
		step := waitStep("bad", "")
		step.OnFailure = policy
		return step
	}
	t.Run("PIPE-304 the run fails at its trigger, and the job run beside it ends", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, bad(""), jobStep("beside"), jobStep("next", "bad"))
		assert.Equal(t, domain.WfStatusFailed, run.Status, "the answer to the trigger")
		ended, err := s.queries.GetPipelineRun(context.Background(), run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.WfStatusFailed, ended.Status)
		assert.Contains(t, ended.Error, "event_key is empty")
		assert.Equal(t, domain.StepFailed, s.step(t, run.ID, "bad").Status)
		assert.Equal(t, domain.StepCanceled, s.step(t, run.ID, "next").Status)
		beside, err := s.queries.GetRun(context.Background(), s.step(t, run.ID, "beside").JobRunID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCanceled, beside.Status)
	})
	t.Run("PIPE-304 continue starts the step after it", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, bad(domain.Continue), jobStep("next", "bad"))
		require.Equal(t, domain.StepFailed, s.step(t, run.ID, "bad").Status)
		s.completeAndReport(t, run.ID, "next")
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
	})
	t.Run("PIPE-304 skip_dependents skips the steps after it", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, bad(domain.SkipDependents), jobStep("next", "bad"), jobStep("other"))
		assert.Equal(t, domain.StepSkipped, s.step(t, run.ID, "next").Status)
		s.completeAndReport(t, run.ID, "other")
		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
	})
	t.Run("PIPE-304 a child whose first step cannot start fails the step of its parent", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, childStep("call", s.define(t, bad(""))), jobStep("next", "call"))
		assert.Equal(t, domain.StepFailed, s.step(t, run.ID, "call").Status)
		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
	})
}

// PIPE-305: a child pipeline at its run limit waits, also as a first step, and starts once it has room. The wait uses
// no retry, so it never ends as a dead letter.
func TestConform_PIPE305_AChildAtItsRunLimitStartsWhenThereIsRoom(t *testing.T) {
	ctx := context.Background()
	for name, deps := range map[string][]string{"first step": nil, "later step": {"first"}} {
		t.Run("PIPE-305 "+name, func(t *testing.T) {
			s := newTimerStack(t)
			child := s.define(t, jobStep("c"))
			s.set(t, child, "max_concurrent_runs = 1")
			busy, err := s.engine.TriggerPipeline(ctx, child, s.project, nil, domain.TriggerManual, nil, nil)
			require.NoError(t, err)
			run := s.run(t, jobStep("first"), childStep("call", child, deps...))
			s.completeAndReport(t, run.ID, "first")
			assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "first").Status, "the result of the first step")
			waiting := s.step(t, run.ID, "call")
			assert.Equal(t, domain.StepWaiting, waiting.Status)
			assert.Nil(t, waiting.StartedAt)
			assert.Empty(t, s.deadLetters(t), "after more tries than a failed event gets")

			s.finish(t, busy.ID, "c", domain.RunStateCompleted, "")
			s.settle(t)
			require.Equal(t, domain.StepRunning, s.step(t, run.ID, "call").Status, "the child has room")
			s.completeAndReport(t, s.childOf(t, run.ID).ID, "c")
			assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
		})
	}
}

// PIPE-306: an error of the database while a step starts fails nothing: the transition rolls back and is tried again.
func TestConform_PIPE306_ADatabaseErrorAtAStartIsTriedAgain(t *testing.T) {
	ctx := context.Background()
	s := newTimerStack(t)
	run := s.run(t, jobStep("first"), waitStep("wait", "order", "first"))
	_, err := s.db.Pool.Exec(ctx, `
		CREATE FUNCTION test_refuse_wait() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'wait lost'; END $$;
		CREATE TRIGGER test_refuse_wait BEFORE INSERT ON run_waits FOR EACH ROW EXECUTE FUNCTION test_refuse_wait()`)
	require.NoError(t, err)
	allow := func() {
		_, err := s.db.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS test_refuse_wait() CASCADE`)
		assert.NoError(t, err)
	}
	t.Cleanup(allow)
	jobRun := s.step(t, run.ID, "first").JobRunID
	s.begin(t, jobRun, time.Minute)
	require.NoError(t, s.queries.UpdateRunStatus(ctx, jobRun, domain.RunStateRunning, domain.RunStateCompleted, nil))
	ended, err := s.queries.GetRun(ctx, jobRun)
	require.NoError(t, err)
	require.ErrorContains(t, s.callback.OnJobRunTerminal(ctx, ended), "wait lost")
	assert.Equal(t, domain.StepWaiting, s.step(t, run.ID, "wait").Status)
	assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))

	allow()
	require.Equal(t, 1, s.fire(t, store.TimerStepAdvance))
	assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "first").Status)
	assert.NotNil(t, s.step(t, run.ID, "wait").StartedAt, "the wait opened")
}
