//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package pipelines

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// prefetchStepOutputs tests.

func TestPipelineProgressionShouldStop(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		status domain.PipelineRunStatus
		want   bool
	}{
		{name: "running", status: domain.WfStatusRunning, want: false},
		{name: "paused", status: domain.WfStatusPaused, want: true},
		{name: "completed", status: domain.WfStatusCompleted, want: true},
		{name: "failed", status: domain.WfStatusFailed, want: true},
		{name: "timed out", status: domain.WfStatusTimedOut, want: true},
		{name: "canceled", status: domain.WfStatusCanceled, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, tt.want, pipelineProgressionShouldStop(&domain.PipelineRun{Status: tt.status}))
		})
	}
}

// TestPipelineProgressionShouldStop_Held pins that a retry that waits for the undo of its old run
// starts no step, though it is running.
func TestPipelineProgressionShouldStop_Held(t *testing.T) {
	t.Parallel()
	run := &domain.PipelineRun{Status: domain.WfStatusRunning, WaitsForUndoOf: "wfr-old"}
	require.True(t, pipelineProgressionShouldStop(run))
	now := time.Now()
	run.StartedAt = &now
	require.False(t, pipelineProgressionShouldStop(run))
}

// TestPrefetchStepOutputs_BatchesAllDeps verifies that a single
// GetStepOutputs call is made with the deduplicated union of all
// DependsOn refs across runnable step runs.
// Covers: callback_progression.go prefetchStepOutputs batching logic.
func TestPrefetchStepOutputs_BatchesAllDeps(t *testing.T) {
	t.Parallel()

	var capturedRefs []string
	callCount := 0

	ms := &mockCallbackStore{
		getStepOutputsFn: func(_ context.Context, _ string, refs []string) (map[string]json.RawMessage, error) {
			callCount++
			capturedRefs = refs
			out := make(map[string]json.RawMessage, len(refs))
			for _, r := range refs {
				out[r] = json.RawMessage(fmt.Sprintf(`{"ref":%q}`, r))
			}
			return out, nil
		},
	}
	cb := newTestCallback(ms)

	stepByRef := map[string]domain.PipelineStep{
		"step-a": {StepRef: "step-a", DependsOn: []string{"root"}},
		"step-b": {StepRef: "step-b", DependsOn: []string{"root", "step-x"}},
		"step-c": {StepRef: "step-c", DependsOn: []string{"root", "step-y"}},
	}
	runnableStepRuns := []domain.PipelineStepRun{
		{ID: "sr-a", StepRef: "step-a", Status: domain.StepPending, DepsCompleted: 1, DepsRequired: 1},
		{ID: "sr-b", StepRef: "step-b", Status: domain.StepPending, DepsCompleted: 2, DepsRequired: 2},
		{ID: "sr-c", StepRef: "step-c", Status: domain.StepPending, DepsCompleted: 2, DepsRequired: 2},
	}

	outputs, err := cb.prefetchStepOutputs(context.Background(), testScope(), "wr-1", runnableStepRuns, stepByRef)
	require.NoError(t,
		err)
	require.Equal(t, 1,
		callCount)

	// Verify the unique dep refs: root, step-x, step-y (order may vary).
	sort.Strings(capturedRefs)
	want := []string{"root", "step-x", "step-y"}
	require.Len(t, capturedRefs,
		len(want))

	for i := range want {
		require.Equal(t, want[i], capturedRefs[i])
	}
	require.Len(t, outputs,
		3)

	// Verify outputs contain all 3 keys.
}

// TestPrefetchStepOutputs_NoDeps_ReturnsNil verifies that when all
// runnable steps have no DependsOn, GetStepOutputs is never called
// and nil is returned.
// Covers: callback_progression.go L646-648 (len(allDeps) == 0 early return).
func TestPrefetchStepOutputs_NoDeps_ReturnsNil(t *testing.T) {
	t.Parallel()

	called := false
	ms := &mockCallbackStore{
		getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
			called = true
			return nil, nil
		},
	}
	cb := newTestCallback(ms)

	stepByRef := map[string]domain.PipelineStep{
		"step-a": {StepRef: "step-a", DependsOn: nil},
		"step-b": {StepRef: "step-b", DependsOn: []string{}},
	}
	runnableStepRuns := []domain.PipelineStepRun{
		{ID: "sr-a", StepRef: "step-a", Status: domain.StepPending},
		{ID: "sr-b", StepRef: "step-b", Status: domain.StepPending},
	}

	outputs, err := cb.prefetchStepOutputs(context.Background(), testScope(), "wr-1", runnableStepRuns, stepByRef)
	require.NoError(t,
		err)
	require.Nil(t, outputs)
	require.False(t, called)
}

// TestPrefetchStepOutputs_SkipsTerminalAndRunning verifies that
// terminal (completed/failed/skipped/canceled) and running step runs
// are excluded from dependency collection.
// Covers: callback_progression.go L637-639 (IsTerminal / StepRunning guard).
func TestPrefetchStepOutputs_SkipsTerminalAndRunning(t *testing.T) {
	t.Parallel()

	var capturedRefs []string
	ms := &mockCallbackStore{
		getStepOutputsFn: func(_ context.Context, _ string, refs []string) (map[string]json.RawMessage, error) {
			capturedRefs = refs
			out := make(map[string]json.RawMessage, len(refs))
			for _, r := range refs {
				out[r] = json.RawMessage(`{}`)
			}
			return out, nil
		},
	}
	cb := newTestCallback(ms)

	stepByRef := map[string]domain.PipelineStep{
		"completed-step": {StepRef: "completed-step", DependsOn: []string{"should-not-appear-1"}},
		"failed-step":    {StepRef: "failed-step", DependsOn: []string{"should-not-appear-2"}},
		"running-step":   {StepRef: "running-step", DependsOn: []string{"should-not-appear-3"}},
		"pending-step":   {StepRef: "pending-step", DependsOn: []string{"only-this-dep"}},
	}
	runnableStepRuns := []domain.PipelineStepRun{
		{ID: "sr-1", StepRef: "completed-step", Status: domain.StepCompleted},
		{ID: "sr-2", StepRef: "failed-step", Status: domain.StepFailed},
		{ID: "sr-3", StepRef: "running-step", Status: domain.StepRunning},
		{ID: "sr-4", StepRef: "pending-step", Status: domain.StepPending},
	}

	outputs, err := cb.prefetchStepOutputs(context.Background(), testScope(), "wr-1", runnableStepRuns, stepByRef)
	require.NoError(t,
		err)
	require.False(t, len(capturedRefs) !=
		1 || capturedRefs[0] != "only-this-dep",
	)
	require.Len(t, outputs,
		1)
}

// TestPrefetchStepOutputs_Error_PropagatedCorrectly verifies that a
// store error from GetStepOutputs is wrapped and propagated.
// Covers: callback_progression.go L654-656 (error wrapping).
func TestPrefetchStepOutputs_Error_PropagatedCorrectly(t *testing.T) {
	t.Parallel()

	storeErr := errors.New("db connection lost")
	ms := &mockCallbackStore{
		getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
			return nil, storeErr
		},
	}
	cb := newTestCallback(ms)

	stepByRef := map[string]domain.PipelineStep{
		"step-a": {StepRef: "step-a", DependsOn: []string{"root"}},
	}
	runnableStepRuns := []domain.PipelineStepRun{
		{ID: "sr-a", StepRef: "step-a", Status: domain.StepPending},
	}

	_, err := cb.prefetchStepOutputs(context.Background(), testScope(), "wr-1", runnableStepRuns, stepByRef)
	require.Error(t, err)
	require.ErrorIs(t, err, storeErr)
}

// TestPrefetchStepOutputs_EmptySlice verifies that an empty runnable
// step run slice returns nil, nil without calling the store.
// Covers: callback_progression.go L646-648 (len(allDeps) == 0).
func TestPrefetchStepOutputs_EmptySlice(t *testing.T) {
	t.Parallel()

	called := false
	ms := &mockCallbackStore{
		getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
			called = true
			return nil, nil
		},
	}
	cb := newTestCallback(ms)

	outputs, err := cb.prefetchStepOutputs(context.Background(), testScope(), "wr-1", nil, nil)
	require.NoError(t,
		err)
	require.Nil(t, outputs)
	require.False(t, called)
}

// TestPrefetchStepOutputs_AllTerminal verifies that when every step
// run is terminal or running, no store call is made.
// Covers: callback_progression.go L637-639 + L646-648.
func TestPrefetchStepOutputs_AllTerminal(t *testing.T) {
	t.Parallel()

	called := false
	ms := &mockCallbackStore{
		getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
			called = true
			return nil, nil
		},
	}
	cb := newTestCallback(ms)

	stepByRef := map[string]domain.PipelineStep{
		"a": {StepRef: "a", DependsOn: []string{"x"}},
		"b": {StepRef: "b", DependsOn: []string{"y"}},
	}
	runs := []domain.PipelineStepRun{
		{ID: "sr-1", StepRef: "a", Status: domain.StepCompleted},
		{ID: "sr-2", StepRef: "b", Status: domain.StepRunning},
	}

	outputs, err := cb.prefetchStepOutputs(context.Background(), testScope(), "wr-1", runs, stepByRef)
	require.NoError(t,
		err)
	require.Nil(t, outputs)
	require.False(t, called)
}

// scheduleRunnableSteps: condition evaluates to false → step skipped.

// TestScheduleRunnableSteps_ConditionFalse_StepSkipped verifies that
// when a step's condition evaluates to false, the step run is marked
// StepSkipped and is NOT started via the engine.
// Covers: callback_progression.go L110-118 (condition=false → skip path).
func TestScheduleRunnableSteps_ConditionFalse_StepSkipped(t *testing.T) {
	t.Parallel()

	var skippedID string
	var skippedStatus domain.StepRunStatus
	ms := &mockCallbackStore{
		updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
			skippedID = id
			skippedStatus = status
			return nil
		},
		// GetStepOutputs returns empty (no deps to fetch).
		getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
			return map[string]json.RawMessage{}, nil
		},
		// recordDecision needs createPipelineStepDecisionFn to not panic.
		createPipelineStepDecisionFn: func(_ context.Context, _ *domain.PipelineStepDecision) error {
			return nil
		},
	}
	cb := newTestCallback(ms)

	// Build a condition that evaluates to false: step_status where
	// dep-x has status "completed" but stepStatuses says "failed".
	cond := json.RawMessage(`{"type":"step_status","step_ref":"dep-x","status":"completed"}`)

	steps := []domain.PipelineStep{
		{StepRef: "guarded", DependsOn: []string{"dep-x"}, Condition: cond, OnFailure: domain.FailPipeline},
	}
	stepStatuses := map[string]domain.StepRunStatus{
		"dep-x": domain.StepFailed, // Condition wants "completed"; will evaluate to false.
	}
	wfRun := &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}

	runnableStepRuns := []domain.PipelineStepRun{
		{
			ID:            "sr-guarded",
			PipelineRunID: "wr-1",
			StepRef:       "guarded",
			Status:        domain.StepPending,
			DepsCompleted: 1,
			DepsRequired:  1,
		},
	}

	err := cb.scheduleRunnableSteps(
		context.Background(),
		wfRun,
		steps,
		stepStatuses,
		nil, // no running steps
		runnableStepRuns,
	)
	require.NoError(t,
		err)
	require.Equal(t, "sr-guarded",
		skippedID,
	)
	require.Equal(t, domain.
		StepSkipped,
		skippedStatus,
	)
	require.Equal(t, domain.
		StepSkipped,
		stepStatuses["guarded"])
}

// Cost gate tests (engine_steps.go L99-119).

// NOTE: The mockEngineStore has GetJobCostEstimate hardcoded to return (nil, nil)
// with no configurable hook. To properly test the cost gate trigger path
// (engine_steps.go L97-135), the following changes would be needed:
//
// 1. Add `getJobCostEstimateFn func(ctx context.Context, jobID string) (*domain.JobCostEstimate, error)`
//    to mockEngineStore.
// 2. Update GetJobCostEstimate method to dispatch to the hook.
//
// The test would then:
//   - Set step.CostGateThresholdMicrousd = 1000, step.JobID = "job-1"
//   - Mock GetJobCostEstimate to return &domain.JobCostEstimate{AvgCostMicrousd: 2000}
//   - Verify UpdateStepRunStatus is called with StepWaiting
//   - Verify CreatePipelineStepApproval is called with ID prefix "costgate:"
//   - Verify stepRun.Status is set to StepWaiting after startStep returns
//
// The existing tests TestStepExecution_CostGateZeroThreshold and
// TestStepExecution_CostGateNegativeThreshold in engine_adversarial_test.go
// only cover the NOT-triggered paths.

// TestCostGate_BelowThreshold_Proceeds verifies that when the cost estimate
// is below the threshold, the step proceeds normally (not gated).
// This works with the existing hardcoded mock that returns nil estimate.
// Covers: engine_steps.go L97-99 (condition short-circuits).
func TestCostGate_BelowThreshold_Proceeds(t *testing.T) {
	t.Parallel()

	enqueued := false
	es := &mockEngineStore{
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
			return nil, nil
		},
	}
	eq := &mockEngineQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			enqueued = true
			return nil
		},
	}
	engine := NewPipelineEngine(es, eq, slog.Default())

	step := &domain.PipelineStep{
		StepRef:                   "deploy",
		StepType:                  domain.PipelineStepTypeJob,
		JobID:                     "job-1",
		CostGateThresholdMicrousd: 5000, // Threshold set, but mock returns nil estimate.
		OnFailure:                 domain.FailPipeline,
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1", StepRef: "deploy"}
	wfRun := &domain.PipelineRun{
		ProjectID:  "proj-1",
		ID:         "wr-1",
		PipelineID: "wf-1",
		Status:     domain.WfStatusRunning,
	}
	require.NoError(t,
		engine.startStep(context.Background(), stepRun,
			step,
			wfRun, nil,
		),
	)
	require.True(t, enqueued)
}
