//go:build integration

package pipelines_test

import (
	"context"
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
