//go:build integration

package pipelines_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/testutil"
)

// define stores a pipeline of the steps and returns its id. A job step with no job runs the job of the stack.
func (s *timerStack) define(t *testing.T, steps ...domain.PipelineStep) string {
	t.Helper()
	ctx := context.Background()
	pipeline := testutil.MustCreatePipeline(t, ctx, s.queries, &testutil.PipelineOpts{ProjectID: &s.project})
	for i := range steps {
		step := steps[i]
		step.PipelineID = pipeline.ID
		if step.StepType == domain.PipelineStepTypeJob && step.JobID == "" {
			step.JobID = s.jobID
		}
		require.NoError(t, testutil.AddPipelineStep(ctx, s.queries, &step))
	}
	return pipeline.ID
}

// PIPE-267: a new run cannot turn off a step that the condition of another step reads, since that condition could never
// be evaluated. The refusal names both steps and stores no run. It holds for a trigger and for a retry of a run that
// was stored with such overrides.
func TestConform_PIPE267_ARunCannotTurnOffAStepThatAConditionReads(t *testing.T) {
	ctx := context.Background()
	s := newTimerStack(t)
	ship := jobStep("ship", "lint", "build")
	ship.Condition = json.RawMessage(`{"type":"step_status","step_ref":"lint","status":"completed"}`)
	id := s.define(t, jobStep("lint"), jobStep("build"), ship)
	trigger := func(off ...string) (*domain.PipelineRun, error) {
		overrides := make([]domain.StepOverride, 0, len(off))
		for _, ref := range off {
			overrides = append(overrides, domain.StepOverride{StepRef: ref})
		}
		return s.engine.TriggerPipeline(ctx, id, s.project, nil, domain.TriggerManual, overrides, nil)
	}

	for _, off := range [][]string{{"lint"}, {"lint", "build"}} {
		_, err := trigger(off...)
		require.ErrorIs(t, err, domain.ErrStepOverrideRefused)
		assert.ErrorContains(t, err, `the condition of step "ship" reads step "lint"`)
	}
	assert.Zero(t, s.countRows(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, id), "a refused trigger stores nothing")

	_, err := trigger("lint", "ship")
	require.NoError(t, err, "the step with the condition is turned off too")
	run, err := trigger("build")
	require.NoError(t, err, "no condition reads the step")

	_, err = s.db.Pool.Exec(ctx, `UPDATE runs SET step_overrides = '[{"step_ref":"lint","enabled":false}]' WHERE id = $1`, run.ID)
	require.NoError(t, err)
	_, err = s.cancelRuns(ctx, run.ID)
	require.NoError(t, err, "a run stored with such overrides can still be ended")
	_, err = s.engine.RetryPipelineRun(ctx, run.ID)
	require.ErrorIs(t, err, domain.ErrStepOverrideRefused)
	_, err = s.engine.RetryPipelineStep(ctx, run.ID, "build")
	require.ErrorIs(t, err, domain.ErrStepOverrideRefused)
}

// PIPE-012: a dependency listed twice counts once, also when the trigger turns the step it names off, alone or with
// another step.
func TestConform_PIPE012_ADependencyListedTwiceCanBeTurnedOff(t *testing.T) {
	s := newTimerStack(t)
	steps := []domain.PipelineStep{jobStep("a"), jobStep("b", "a", "a"), jobStep("c")}
	require.NoError(t, pipelines.ValidateDAG(steps))
	id := s.define(t, steps...)
	for name, overrides := range map[string][]domain.StepOverride{
		"alone":             {{StepRef: "a"}},
		"with another step": {{StepRef: "a"}, {StepRef: "c"}},
	} {
		run, err := s.engine.TriggerPipeline(context.Background(), id, s.project, nil, domain.TriggerManual, overrides, nil)
		require.NoError(t, err, name)
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "b").Status, name)
	}
}
