//go:build integration

package pipelines_test

import (
	"cmp"
	"encoding/json"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
)

// PIPE-166, PIPE-168: the simulator and the engine are given the same definition and the
// same end for each step, and must agree on how every step and the run end.
func TestConform_SimulatorAgreesWithTheEngine_PIPE166_PIPE168(t *testing.T) {
	onFailure := func(step domain.PipelineStep, policy domain.FailurePolicy) domain.PipelineStep {
		step.OnFailure = policy
		return step
	}
	when := func(step domain.PipelineStep, ref, status string) domain.PipelineStep {
		step.Condition = json.RawMessage(`{"type":"step_status","step_ref":"` + ref + `","status":"` + status + `"}`)
		return step
	}
	for _, tc := range []struct {
		name        string
		steps       []domain.PipelineStep
		fails       []string
		maxParallel int
	}{
		{name: "linear", steps: []domain.PipelineStep{jobStep("a"), jobStep("b", "a"), jobStep("c", "b")}},
		{name: "parallel", steps: []domain.PipelineStep{jobStep("a"), jobStep("b", "a"), jobStep("c", "a"), jobStep("d", "b", "c")}},
		{name: "parallel under a limit", maxParallel: 1, steps: []domain.PipelineStep{jobStep("a"), jobStep("b"), jobStep("c"), jobStep("d", "a")}},
		{name: "a dependency named twice", steps: []domain.PipelineStep{jobStep("a"), jobStep("b", "a", "a")}},
		{name: "conditional", steps: []domain.PipelineStep{
			jobStep("a"), when(jobStep("yes", "a"), "a", "completed"), when(jobStep("no", "a"), "a", "failed"), jobStep("after", "no"),
		}},
		{name: "a failure ends the run", fails: []string{"a"}, steps: []domain.PipelineStep{jobStep("a"), jobStep("b"), jobStep("c", "a")}},
		{name: "a failure skips what depends on it", fails: []string{"a"}, steps: []domain.PipelineStep{
			onFailure(jobStep("a"), domain.SkipDependents), jobStep("b"), jobStep("c", "a"), jobStep("d", "c"),
		}},
		{name: "a failure goes on", fails: []string{"a"}, steps: []domain.PipelineStep{
			onFailure(jobStep("a"), domain.Continue), jobStep("b", "a"), when(jobStep("cleanup", "a"), "a", "failed"),
		}},
		{name: "many failures", fails: []string{"a", "b", "d"}, steps: []domain.PipelineStep{
			onFailure(jobStep("a"), domain.Continue), onFailure(jobStep("b"), domain.SkipDependents),
			jobStep("c", "a"), onFailure(jobStep("d", "a"), domain.Continue), jobStep("e", "b"),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			injected := make(map[string]string)
			for _, ref := range tc.fails {
				injected[ref] = "boom"
			}
			// Each step takes a time of its own, so that the order of the ends is certain.
			steps := slices.Clone(tc.steps)
			for i := range steps {
				steps[i].ExpectedDurationSecs = 10 + i
			}
			simulated, err := pipelines.SimulatePipeline(t.Context(), steps, &pipelines.SimulateRequest{
				Mode: pipelines.SimModeFailureInjection, FailureInjection: injected, MaxParallelSteps: tc.maxParallel,
			}, nil)
			require.NoError(t, err)

			s := newTimerStack(t)
			s.maxParallel = tc.maxParallel
			run := s.run(t, steps...)
			ends := slices.Clone(simulated.ExecutionPlan)
			slices.SortFunc(ends, func(a, b pipelines.SimulatedStep) int { return cmp.Compare(a.EndsAtMs, b.EndsAtMs) })
			want := make(map[string]domain.StepRunStatus)
			for _, step := range ends {
				want[step.StepRef] = step.Status
				switch step.Status {
				case domain.StepCompleted:
					s.finish(t, run.ID, step.StepRef, domain.RunStateCompleted, `{}`)
				case domain.StepFailed:
					s.finish(t, run.ID, step.StepRef, domain.RunStateFailed, "")
				default:
				}
			}

			assert.Equal(t, want, maps.Collect(maps.All(s.stepStatuses(t, run.ID))))
			ended, err := s.queries.GetPipelineRun(t.Context(), run.ID)
			require.NoError(t, err)
			assert.Equal(t, simulated.Status, ended.Status)
		})
	}
}
