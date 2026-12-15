package pipelines

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestSimulate_DryRun_LinearDAG_PIPE166(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", StepType: "job", ExpectedDurationSecs: 10},
		{StepRef: "b", StepType: "job", DependsOn: []string{"a"}, ExpectedDurationSecs: 20},
		{StepRef: "c", StepType: "job", DependsOn: []string{"b"}, ExpectedDurationSecs: 30},
	}
	req := &SimulateRequest{Mode: SimModeDryRun}

	result, err := SimulatePipeline(context.Background(), steps, req, nil)
	require.NoError(t, err)
	require.Len(t, result.ExecutionPlan,

		3)
	assert.Equal(t, "a", result.
		ExecutionPlan[0].StepRef)
	assert.Equal(t, "c", result.
		ExecutionPlan[2].StepRef)
	assert.Equal(t, 60, result.
		EstimatedDuration,
	)
	assert.Equal(t, []int{0, 1, 2}, []int{
		result.ExecutionPlan[0].ParallelGroup,
		result.ExecutionPlan[1].ParallelGroup,
		result.ExecutionPlan[2].ParallelGroup,
	})
	require.Len(t, result.DAG.Edges, 2)
	assert.Equal(t, DAGEdge{From: "a", To: "b"}, result.DAG.Edges[0])
	assert.Equal(t, DAGEdge{From: "b", To: "c"}, result.DAG.Edges[1])
}

func TestSimulate_DryRun_ParallelBranches(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", StepType: "job", ExpectedDurationSecs: 5},
		{StepRef: "b", StepType: "job", DependsOn: []string{"a"}, ExpectedDurationSecs: 10},
		{StepRef: "c", StepType: "job", DependsOn: []string{"a"}, ExpectedDurationSecs: 20},
	}
	req := &SimulateRequest{Mode: SimModeDryRun}

	result, err := SimulatePipeline(context.Background(), steps, req, nil)
	require.NoError(t, err)

	// b and c should be in the same parallel group.
	bGroup := -1
	cGroup := -1
	for _, s := range result.ExecutionPlan {
		if s.StepRef == "b" {
			bGroup = s.ParallelGroup
		}
		if s.StepRef == "c" {
			cGroup = s.ParallelGroup
		}
	}
	assert.Equal(t, cGroup,
		bGroup)
}

func TestSimulate_DryRun_ConditionalBranch(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", StepType: "job"},
		{StepRef: "b", StepType: "job", DependsOn: []string{"a"}, Condition: json.RawMessage(`{"type":"step_status","step_ref":"a","status":"completed"}`)},
	}
	req := &SimulateRequest{Mode: SimModeDryRun}

	result, err := SimulatePipeline(context.Background(), steps, req, nil)
	require.NoError(t, err)
	assert.True(t, result.
		ConditionResults["b"])
	assert.False(t, result.ExecutionPlan[1].ConditionMet ==
		nil || !*result.ExecutionPlan[1].ConditionMet)
}

func TestSimulate_DryRun_NonLinearConditionalBranches(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", StepType: "job"},
		{StepRef: "b", StepType: "job", DependsOn: []string{"a"}, Condition: json.RawMessage(`{"type":"step_status","step_ref":"a","status":"completed"}`)},
		{StepRef: "c", StepType: "job", DependsOn: []string{"a"}, Condition: json.RawMessage(`{"type":"step_status","step_ref":"a","status":"failed"}`)},
	}
	req := &SimulateRequest{Mode: SimModeDryRun}

	result, err := SimulatePipeline(context.Background(), steps, req, nil)
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"b": true, "c": false}, result.ConditionResults)
	require.Len(t, result.ExecutionPlan, 3)
	assert.Equal(t, map[string]domain.StepRunStatus{
		"a": domain.StepCompleted, "b": domain.StepCompleted, "c": domain.StepSkipped,
	}, simulatedStatuses(result))
}

func TestSimulate_CostEstimation_PIPE167(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", StepType: "job", JobID: "job-1"},
		{StepRef: "b", StepType: "job", JobID: "job-2", DependsOn: []string{"a"}},
	}
	costs := map[string]int64{
		"job-1": 1000,
		"job-2": 2500,
	}
	req := &SimulateRequest{Mode: SimModeDryRun}

	result, err := SimulatePipeline(context.Background(), steps, req, costs)
	require.NoError(t, err)
	assert.EqualValues(t, 3500, result.
		EstimatedCost,
	)
}

func TestSimulate_FailureInjection_SingleStep_PIPE168(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", StepType: "job"},
		{StepRef: "b", StepType: "job", DependsOn: []string{"a"}},
		{StepRef: "c", StepType: "job", DependsOn: []string{"b"}},
	}
	req := &SimulateRequest{
		Mode:             SimModeFailureInjection,
		FailureInjection: map[string]string{"b": "simulated failure"},
	}

	result, err := SimulatePipeline(context.Background(), steps, req, nil)
	require.NoError(t, err)
	require.Len(t, result.FailurePaths,

		1)
	assert.Equal(t, "b", result.
		FailurePaths[0].StepRef)
	assert.Equal(t, "simulated failure",

		result.
			FailurePaths[0].Error)
}

func TestSimulate_FailureInjection_WithCompensation(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", StepType: "job", CompensationJobID: "comp-a"},
		{StepRef: "b", StepType: "job", DependsOn: []string{"a"}},
	}
	req := &SimulateRequest{
		Mode:             SimModeFailureInjection,
		FailureInjection: map[string]string{"b": "boom"},
		UndoOnFailure:    true,
	}

	result, err := SimulatePipeline(context.Background(), steps, req, nil)
	require.NoError(t, err)

	assert.Equal(t, domain.WfStatusFailed, result.Status)
	assert.Equal(t, []string{"a"}, result.UndoOrder)
	assert.True(t, result.ExecutionPlan[0].WouldCompensate)
	assert.False(t, result.ExecutionPlan[1].WouldCompensate, "a failed step with no undo job is not taken back")
}

func simulatedStatuses(result *SimulationResult) map[string]domain.StepRunStatus {
	statuses := make(map[string]domain.StepRunStatus, len(result.ExecutionPlan))
	for i := range result.ExecutionPlan {
		statuses[result.ExecutionPlan[i].StepRef] = result.ExecutionPlan[i].Status
	}
	return statuses
}

func TestSimulate_FailurePolicy_PIPE168(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		policy domain.FailurePolicy
		run    domain.PipelineRunStatus
		after  domain.StepRunStatus
		other  domain.StepRunStatus
	}{
		{policy: domain.FailPipeline, run: domain.WfStatusFailed, after: domain.StepCanceled, other: domain.StepCanceled},
		{policy: domain.SkipDependents, run: domain.WfStatusFailed, after: domain.StepSkipped, other: domain.StepCompleted},
		{policy: domain.Continue, run: domain.WfStatusCompleted, after: domain.StepCompleted, other: domain.StepCompleted},
	} {
		t.Run(string(tc.policy), func(t *testing.T) {
			t.Parallel()
			steps := []domain.PipelineStep{
				{StepRef: "bad", OnFailure: tc.policy, ExpectedDurationSecs: 1},
				{StepRef: "after", DependsOn: []string{"bad"}, ExpectedDurationSecs: 1},
				{StepRef: "other", ExpectedDurationSecs: 5},
			}
			result, err := SimulatePipeline(t.Context(), steps, &SimulateRequest{
				Mode: SimModeFailureInjection, FailureInjection: map[string]string{"bad": "boom"},
			}, nil)
			require.NoError(t, err)
			assert.Equal(t, tc.run, result.Status)
			assert.Equal(t, map[string]domain.StepRunStatus{
				"bad": domain.StepFailed, "after": tc.after, "other": tc.other,
			}, simulatedStatuses(result))
		})
	}
}

func TestSimulate_DAGVisualizationData(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", StepType: "job"},
		{StepRef: "b", StepType: "job", DependsOn: []string{"a"}},
		{StepRef: "c", StepType: "sleep", DependsOn: []string{"a"}},
	}
	req := &SimulateRequest{Mode: SimModeDryRun}

	result, err := SimulatePipeline(context.Background(), steps, req, nil)
	require.NoError(t, err)
	assert.Len(t, result.DAG.
		Nodes,
		3)
	assert.Len(t, result.DAG.
		Edges,
		2)
}

func TestSimulate_EmptyPayload_PIPE170(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", StepType: "job"},
	}
	req := &SimulateRequest{Mode: SimModeDryRun, Payload: nil}

	result, err := SimulatePipeline(context.Background(), steps, req, nil)
	require.NoError(t, err)
	require.Len(t, result.ExecutionPlan,

		1)
}

func TestSimulate_NilRequest(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{{StepRef: "a"}}
	_, err := SimulatePipeline(context.Background(), steps, nil, nil)
	assert.Error(t, err)
}

func TestSimulate_NoSteps(t *testing.T) {
	t.Parallel()
	req := &SimulateRequest{Mode: SimModeDryRun}
	_, err := SimulatePipeline(context.Background(), nil, req, nil)
	assert.Error(t, err)
}

func BenchmarkSimulatePipeline_Chain100(b *testing.B) {
	steps := make([]domain.PipelineStep, 100)
	for i := range steps {
		steps[i] = domain.PipelineStep{
			StepRef:              fmt.Sprintf("step-%03d", i),
			StepType:             domain.PipelineStepTypeJob,
			ExpectedDurationSecs: 1,
		}
		if i > 0 {
			steps[i].DependsOn = []string{steps[i-1].StepRef}
		}
	}
	req := &SimulateRequest{Mode: SimModeDryRun}

	b.ReportAllocs()
	for b.Loop() {
		result, err := SimulatePipeline(context.Background(), steps, req, nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.ExecutionPlan) != len(steps) {
			b.Fatalf("execution plan length = %d, want %d", len(result.ExecutionPlan), len(steps))
		}
	}
}

func BenchmarkSimulatePipeline_Chain1000(b *testing.B) {
	steps := make([]domain.PipelineStep, 1000)
	for i := range steps {
		steps[i] = domain.PipelineStep{
			StepRef:              fmt.Sprintf("step-%04d", i),
			StepType:             domain.PipelineStepTypeJob,
			ExpectedDurationSecs: 1,
		}
		if i > 0 {
			steps[i].DependsOn = []string{steps[i-1].StepRef}
		}
	}
	req := &SimulateRequest{Mode: SimModeDryRun}

	b.ReportAllocs()
	for b.Loop() {
		result, err := SimulatePipeline(context.Background(), steps, req, nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.ExecutionPlan) != len(steps) {
			b.Fatalf("execution plan length = %d, want %d", len(result.ExecutionPlan), len(steps))
		}
		if result.EstimatedDuration != len(steps) {
			b.Fatalf("estimated duration = %d, want %d", result.EstimatedDuration, len(steps))
		}
	}
}

// ValidateSimulateRequest tests.

func TestValidateSimulateRequest_Valid_PIPE169(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{{StepRef: "a"}}
	req := &SimulateRequest{Mode: SimModeDryRun}
	assert.NoError(t, ValidateSimulateRequest(
		req, steps),
	)
}

func TestValidateSimulateRequest_InvalidMode(t *testing.T) {
	t.Parallel()
	req := &SimulateRequest{Mode: "invalid"}
	err := ValidateSimulateRequest(req, nil)
	assert.Error(t, err)
}

func TestValidateSimulateRequest_InvalidFailureInjection(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{{StepRef: "a"}}
	req := &SimulateRequest{
		Mode:             SimModeFailureInjection,
		FailureInjection: map[string]string{"nonexistent": "boom"},
	}
	err := ValidateSimulateRequest(req, steps)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "nonexistent")
}

func TestValidateSimulateRequest_ValidFailureInjection(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{{StepRef: "a"}, {StepRef: "b"}}
	req := &SimulateRequest{
		Mode: SimModeFailureInjection,
		FailureInjection: map[string]string{
			"a": "boom",
			"b": "again",
		},
	}
	require.NoError(t, ValidateSimulateRequest(req, steps))
}

func TestValidateSimulateRequest_SingleInvalidFailureInjection(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{{StepRef: "a"}}
	req := &SimulateRequest{
		Mode:             SimModeFailureInjection,
		FailureInjection: map[string]string{"missing": "boom"},
	}
	err := ValidateSimulateRequest(req, steps)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing")
}

func TestValidateSimulateRequest_NilRequest(t *testing.T) {
	t.Parallel()
	err := ValidateSimulateRequest(nil, nil)
	assert.Error(t, err)
}

func BenchmarkValidateSimulateRequest(b *testing.B) {
	steps := make([]domain.PipelineStep, 100)
	for i := range steps {
		steps[i] = domain.PipelineStep{StepRef: fmt.Sprintf("step-%03d", i)}
	}

	b.Run("no_failure_injection", func(b *testing.B) {
		req := &SimulateRequest{Mode: SimModeDryRun}
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidateSimulateRequest(req, steps); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("single_failure_injection", func(b *testing.B) {
		req := &SimulateRequest{
			Mode:             SimModeFailureInjection,
			FailureInjection: map[string]string{"step-099": "boom"},
		}
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidateSimulateRequest(req, steps); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// Fuzz tests.

func FuzzSimulate_RandomPayloads(f *testing.F) {
	f.Add([]byte(`{"key":"value"}`))
	f.Add([]byte(`null`))
	f.Add([]byte(`"string"`))
	f.Add([]byte(`[1,2,3]`))
	f.Add([]byte(``))

	f.Fuzz(func(_ *testing.T, payload []byte) {
		steps := []domain.PipelineStep{
			{StepRef: "a", StepType: "job"},
			{StepRef: "b", StepType: "job", DependsOn: []string{"a"}},
		}
		req := &SimulateRequest{
			Mode:    SimModeDryRun,
			Payload: payload,
		}
		// Must never panic.
		_, _ = SimulatePipeline(context.Background(), steps, req, nil)
	})
}

func FuzzSimulate_RandomFailureInjection(f *testing.F) {
	f.Add("a", "error")
	f.Add("b", "")
	f.Add("nonexistent", "boom")

	f.Fuzz(func(_ *testing.T, stepRef, errMsg string) {
		steps := []domain.PipelineStep{
			{StepRef: "a", StepType: "job"},
			{StepRef: "b", StepType: "job", DependsOn: []string{"a"}},
		}
		req := &SimulateRequest{
			Mode:             SimModeFailureInjection,
			FailureInjection: map[string]string{stepRef: errMsg},
		}
		// Must never panic.
		_, _ = SimulatePipeline(context.Background(), steps, req, nil)
	})
}

// Adversarial tests.

func TestSimulate_100StepDAG(t *testing.T) {
	t.Parallel()
	steps := make([]domain.PipelineStep, 100)
	for i := range 100 {
		steps[i] = domain.PipelineStep{
			StepRef:              fmt.Sprintf("step-%03d", i),
			StepType:             "job",
			ExpectedDurationSecs: 1,
		}
		if i > 0 {
			steps[i].DependsOn = []string{steps[i-1].StepRef}
		}
	}
	req := &SimulateRequest{Mode: SimModeDryRun}

	result, err := SimulatePipeline(context.Background(), steps, req, nil)
	require.NoError(t, err)
	assert.Len(t, result.ExecutionPlan,

		100)
}

func TestSimulate_5MBPayload(t *testing.T) {
	t.Parallel()
	largePayload, _ := json.Marshal(map[string]string{"data": strings.Repeat("x", 5*1024*1024)})
	steps := []domain.PipelineStep{{StepRef: "a", StepType: "job"}}
	req := &SimulateRequest{Mode: SimModeDryRun, Payload: largePayload}

	result, err := SimulatePipeline(context.Background(), steps, req, nil)
	require.NoError(t, err)
	assert.Len(t, result.ExecutionPlan,

		1)
}

func TestSimulate_FailureInjectionMultipleSteps(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", StepType: "job"},
		{StepRef: "b", StepType: "job", DependsOn: []string{"a"}, OnFailure: domain.Continue},
		{StepRef: "c", StepType: "job", DependsOn: []string{"a"}},
		{StepRef: "d", StepType: "job", DependsOn: []string{"b", "c"}},
	}
	req := &SimulateRequest{
		Mode: SimModeFailureInjection,
		FailureInjection: map[string]string{
			"b": "error 1",
			"d": "error 2",
		},
	}

	result, err := SimulatePipeline(context.Background(), steps, req, nil)
	require.NoError(t, err)
	assert.Len(t, result.FailurePaths,

		2)
}

func TestSimulate_ModePreservedInResult(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{{StepRef: "a", StepType: "job"}}
	for _, mode := range []SimulationMode{SimModeDryRun, SimModeSandbox, SimModeFailureInjection} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()
			req := &SimulateRequest{Mode: mode}
			result, err := SimulatePipeline(context.Background(), steps, req, nil)
			require.NoError(t, err)
			assert.Equal(t, mode, result.
				Mode,
			)
		})
	}
}
