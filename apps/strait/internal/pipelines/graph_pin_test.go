package pipelines

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func graphStep(ref string, dependsOn ...string) domain.PipelineStep {
	return domain.PipelineStep{StepRef: ref, DependsOn: dependsOn, CompensationJobID: "undo-" + ref}
}

func compensationRefs(t *testing.T, steps []domain.PipelineStep) []string {
	t.Helper()
	stepRuns := make([]domain.PipelineStepRun, len(steps))
	for i := range steps {
		stepRuns[i] = domain.PipelineStepRun{ID: "run-" + steps[i].StepRef, StepRef: steps[i].StepRef, Status: domain.StepCompleted}
	}
	plan, err := BuildCompensationPlan("wr-1", steps, stepRuns)
	require.NoError(t, err)
	require.NotNil(t, plan)
	refs := make([]string, len(plan.Steps))
	for i := range plan.Steps {
		refs[i] = plan.Steps[i].StepRef
	}
	return refs
}

func simulatedOrder(t *testing.T, steps []domain.PipelineStep) []string {
	t.Helper()
	result, err := SimulatePipeline(steps, &SimulateRequest{Mode: SimModeDryRun}, nil)
	require.NoError(t, err)
	refs := make([]string, len(result.ExecutionPlan))
	for i := range result.ExecutionPlan {
		refs[i] = result.ExecutionPlan[i].StepRef
	}
	return refs
}

// TestStepGraphOrders_PIPE208 pins the order each reader of the step graph sees. Undo runs a
// definition backwards when every dependency is listed before its step, and otherwise runs the
// breadth-first order backwards; the simulator lists that breadth-first order.
func TestStepGraphOrders_PIPE208(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		steps     []domain.PipelineStep
		undo      []string
		simulated []string
	}{
		{
			name:      "chain",
			steps:     []domain.PipelineStep{graphStep("a"), graphStep("b", "a"), graphStep("c", "b")},
			undo:      []string{"c", "b", "a"},
			simulated: []string{"a", "b", "c"},
		},
		{
			name:      "chain listed backwards",
			steps:     []domain.PipelineStep{graphStep("c", "b"), graphStep("b", "a"), graphStep("a")},
			undo:      []string{"c", "b", "a"},
			simulated: []string{"a", "b", "c"},
		},
		{
			name:      "two roots listed before their dependents",
			steps:     []domain.PipelineStep{graphStep("c"), graphStep("a"), graphStep("d", "a"), graphStep("b", "c")},
			undo:      []string{"b", "d", "a", "c"},
			simulated: []string{"a", "c", "d", "b"},
		},
		{
			name:      "two roots listed after their dependents",
			steps:     []domain.PipelineStep{graphStep("d", "a"), graphStep("b", "c"), graphStep("c"), graphStep("a")},
			undo:      []string{"b", "d", "c", "a"},
			simulated: []string{"a", "c", "d", "b"},
		},
		{
			name:      "diamond with a repeated dependency",
			steps:     []domain.PipelineStep{graphStep("d", "c", "b", "c"), graphStep("c", "a"), graphStep("b", "a"), graphStep("a")},
			undo:      []string{"d", "c", "b", "a"},
			simulated: []string{"a", "b", "c", "d"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, ValidateDAG(tc.steps))
			assert.Equal(t, tc.undo, compensationRefs(t, tc.steps), "undo order")
			assert.Equal(t, tc.simulated, simulatedOrder(t, tc.steps), "simulated order")
		})
	}

	t.Run("a failed step skips everything downstream, nearest first", func(t *testing.T) {
		t.Parallel()
		steps := []domain.PipelineStep{
			graphStep("join", "right", "left"), graphStep("root"), graphStep("right", "root"),
			graphStep("left", "root"), graphStep("tail", "join"), graphStep("other"),
		}
		assert.Equal(t, []string{"right", "left", "join", "tail"}, descendants(dependentsByRef(steps), "root"))
		assert.Equal(t, []string{"join", "tail"}, descendants(dependentsByRef(steps), "left"))
		assert.Empty(t, descendants(dependentsByRef(steps), "tail"))
	})

	t.Run("a cycle names its steps", func(t *testing.T) {
		t.Parallel()
		err := ValidateDAG([]domain.PipelineStep{graphStep("root"), graphStep("y", "x", "root"), graphStep("x", "y"), graphStep("z", "y")})
		require.EqualError(t, err, "cycle detected involving steps: [x y z]")
	})
}
