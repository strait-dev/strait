package pipelines

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestDebugViewByStepRef_PIPE211 pins that the debug view joins a step run to its step by ref, so
// the view of step runs listed like the definition holds the same steps and edges as any other.
func TestDebugViewByStepRef_PIPE211(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	end := start.Add(2 * time.Second)
	run := &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusCompleted, StartedAt: &start, FinishedAt: &end}
	costs := map[string]int64{"run-a": 3, "run-b": 4}

	for _, tc := range []struct {
		name  string
		steps []domain.PipelineStep
		edges []DataFlowEdge
	}{
		{
			name: "chain",
			steps: []domain.PipelineStep{
				{StepRef: "a"},
				{StepRef: "b", DependsOn: []string{"a"}, StepType: domain.PipelineStepTypeSleep},
				{StepRef: "c", DependsOn: []string{"b"}},
			},
			edges: []DataFlowEdge{
				{FromStepRef: "a", ToStepRef: "b", DataSize: 3},
				{FromStepRef: "b", ToStepRef: "c", DataSize: 4},
			},
		},
		{
			name: "join",
			steps: []domain.PipelineStep{
				{StepRef: "a"},
				{StepRef: "b", StepType: domain.PipelineStepTypeSleep},
				{StepRef: "c", DependsOn: []string{"b", "a"}},
			},
			edges: []DataFlowEdge{
				{FromStepRef: "b", ToStepRef: "c", DataSize: 4},
				{FromStepRef: "a", ToStepRef: "c", DataSize: 3},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			stepRuns := []domain.PipelineStepRun{
				{ID: "run-a", StepRef: "a", Status: domain.StepCompleted, Output: json.RawMessage(`"x"`), StartedAt: &start, FinishedAt: &end},
				{ID: "run-b", StepRef: "b", Status: domain.StepCompleted, Output: json.RawMessage(`"yz"`), Attempt: 2},
				{ID: "run-c", StepRef: "c", Status: domain.StepPending, Error: "boom"},
			}
			listed, err := BuildDebugView(run, tc.steps, stepRuns, nil, costs)
			require.NoError(t, err)
			reversed, err := BuildDebugView(run, tc.steps, []domain.PipelineStepRun{stepRuns[2], stepRuns[1], stepRuns[0]}, nil, costs)
			require.NoError(t, err)

			assert.Equal(t, tc.edges, listed.DataFlow)
			assert.ElementsMatch(t, tc.edges, reversed.DataFlow)
			assert.ElementsMatch(t, listed.Steps, reversed.Steps)
			assert.EqualValues(t, 7, listed.TotalCost)
			assert.EqualValues(t, 2000, listed.TotalDuration)
			assert.EqualValues(t, 2000, listed.Steps[0].Duration)
			assert.Equal(t, "job", listed.Steps[0].StepType)
			assert.Equal(t, "sleep", listed.Steps[1].StepType)
			assert.Equal(t, tc.steps[2].DependsOn, listed.Steps[2].DependsOn)
		})
	}

	t.Run("no dependencies gives an empty edge list", func(t *testing.T) {
		t.Parallel()
		view, err := BuildDebugView(run, []domain.PipelineStep{{StepRef: "a"}}, []domain.PipelineStepRun{{ID: "run-a", StepRef: "a"}}, nil, nil)
		require.NoError(t, err)
		body, err := json.Marshal(view)
		require.NoError(t, err)
		assert.Contains(t, string(body), `"data_flow":[]`)
	})
}
