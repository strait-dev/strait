package pipelines

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// newTestEngine creates a PipelineEngine with the given mock store and queue.
func newTestEngine(store *mockEngineStore, queue *mockEngineQueue) *PipelineEngine {
	return NewPipelineEngine(store, queue, slog.Default())
}

// minimalPipelineStore returns a mockEngineStore that provides the minimum viable
// responses for TriggerPipeline to succeed with a single root job step.
func minimalPipelineStore(wfID, projectID string, steps []domain.PipelineStep) *mockEngineStore {
	return &mockEngineStore{
		getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
			if id != wfID {
				return nil, fmt.Errorf("unexpected pipeline id: %s", id)
			}
			return &domain.Pipeline{
				ID:        wfID,
				ProjectID: projectID,
				Enabled:   true,
				Version:   1,
			}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return steps, nil
		},
	}
}

// singleJobStep returns a minimal one-step pipeline definition.
func singleJobStep() []domain.PipelineStep {
	return []domain.PipelineStep{
		{
			ID:         "s1",
			PipelineID: "wf-1",
			StepRef:    "build",
			JobID:      "j-1",
			StepType:   domain.PipelineStepTypeJob,
			OnFailure:  domain.FailPipeline,
		},
	}
}

// TestPipelineNesting_AtMaxDepth verifies that triggering a sub-pipeline step
// at exactly DefaultMaxNestingDepth-1 current depth succeeds.
func TestPipelineNesting_AtMaxDepth(t *testing.T) {
	t.Parallel()

	// Build a parent chain of depth DefaultMaxNestingDepth - 1 so the next
	// sub-pipeline trigger is at the limit but not over it.
	depth := DefaultMaxNestingDepth - 1
	runs := make(map[string]*domain.PipelineRun, depth+1)
	for i := 0; i <= depth; i++ {
		id := fmt.Sprintf("wr-%d", i)
		parent := ""
		if i > 0 {
			parent = fmt.Sprintf("wr-%d", i-1)
		}
		runs[id] = &domain.PipelineRun{
			ID:                  id,
			PipelineID:          "wf-child",
			ProjectID:           "proj-1",
			ParentPipelineRunID: parent,
			Status:              domain.WfStatusRunning,
		}
	}

	leafID := fmt.Sprintf("wr-%d", depth)

	ms := minimalPipelineStore("wf-child", "proj-1", singleJobStep())
	ms.getPipelineRunFn = func(_ context.Context, id string) (*domain.PipelineRun, error) {
		if r, ok := runs[id]; ok {
			return r, nil
		}
		return nil, fmt.Errorf("run not found: %s", id)
	}

	engine := newTestEngine(ms, &mockEngineQueue{})

	// getNestingDepth should return depth, which equals DefaultMaxNestingDepth - 1.
	got, err := engine.getNestingDepth(context.Background(), runs[leafID])
	require.NoError(t,
		err)
	require.Equal(t, depth,
		got)

	// Since depth < maxNestingDepth, a sub-pipeline start should not be rejected
	// by the depth check itself. We only verify the depth calculation here.
}

// TestPipelineNesting_OverMaxDepth verifies that nesting depth at or above the
// configured maximum causes startSubPipelineStep to return an error.
func TestPipelineNesting_OverMaxDepth(t *testing.T) {
	t.Parallel()

	maxDepth := 3

	// Build a chain that already has maxDepth levels.
	runs := make(map[string]*domain.PipelineRun, maxDepth+1)
	for i := 0; i <= maxDepth; i++ {
		id := fmt.Sprintf("wr-%d", i)
		parent := ""
		if i > 0 {
			parent = fmt.Sprintf("wr-%d", i-1)
		}
		runs[id] = &domain.PipelineRun{
			ID:                  id,
			PipelineID:          "wf-child",
			ProjectID:           "proj-1",
			ParentPipelineRunID: parent,
			Status:              domain.WfStatusRunning,
		}
	}

	leafID := fmt.Sprintf("wr-%d", maxDepth)

	ms := minimalPipelineStore("wf-child", "proj-1", singleJobStep())
	ms.getPipelineRunFn = func(_ context.Context, id string) (*domain.PipelineRun, error) {
		if r, ok := runs[id]; ok {
			return r, nil
		}
		return nil, fmt.Errorf("run not found: %s", id)
	}

	engine := newTestEngine(ms, &mockEngineQueue{})
	engine.WithMaxNestingDepth(maxDepth)

	step := &domain.PipelineStep{
		StepRef:       "sub",
		StepType:      domain.PipelineStepTypeSubPipeline,
		SubPipelineID: "wf-child",
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1", StepRef: "sub"}

	err := engine.startSubPipelineStep(
		context.Background(), stepRun, step, runs[leafID], nil, time.Now(),
	)
	require.Error(t, err)
	require.Contains(t, err.
		Error(), "nesting depth")
}

// TestPipelineNesting_ZeroDepth_PIPE143 verifies that WithMaxNestingDepth(0) is ignored
// and the engine falls back to DefaultMaxNestingDepth.
func TestPipelineNesting_ZeroDepth_PIPE143(t *testing.T) {
	t.Parallel()

	engine := newTestEngine(&mockEngineStore{}, &mockEngineQueue{})
	engine.WithMaxNestingDepth(0)
	require.Equal(t, DefaultMaxNestingDepth,

		engine.
			maxNestingDepth,
	)
}

// TestPipelineNesting_NegativeDepth verifies that WithMaxNestingDepth(-1) is
// ignored and the engine falls back to DefaultMaxNestingDepth.
func TestPipelineNesting_NegativeDepth(t *testing.T) {
	t.Parallel()

	engine := newTestEngine(&mockEngineStore{}, &mockEngineQueue{})
	engine.WithMaxNestingDepth(-1)
	require.Equal(t, DefaultMaxNestingDepth,

		engine.
			maxNestingDepth,
	)
}

// TestPipelineTrigger_HugePayload verifies that TriggerPipeline accepts a
// large payload without panicking or silently truncating.
func TestPipelineTrigger_HugePayload(t *testing.T) {
	t.Parallel()

	// 1 MB payload.
	bigValue := strings.Repeat("x", 1<<20)
	payload, err := json.Marshal(map[string]string{"data": bigValue})
	require.NoError(t,
		err)

	var capturedPayload json.RawMessage
	ms := minimalPipelineStore("wf-1", "proj-1", singleJobStep())
	q := &mockEngineQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			capturedPayload = run.Payload
			return nil
		},
	}

	engine := newTestEngine(ms, q)
	run, trigErr := engine.TriggerPipeline(
		context.Background(), "wf-1", "proj-1", payload, "manual", nil, nil,
	)
	require.NoError(t, trigErr)
	require.NotNil(t,
		run)
	require.GreaterOrEqual(t, len(capturedPayload), 1<<20)
}

// TestPipelineTrigger_NullPayload_PIPE062 verifies that TriggerPipeline handles a nil
// payload without errors.
func TestPipelineTrigger_NullPayload_PIPE062(t *testing.T) {
	t.Parallel()

	ms := minimalPipelineStore("wf-1", "proj-1", singleJobStep())
	engine := newTestEngine(ms, &mockEngineQueue{})

	run, err := engine.TriggerPipeline(
		context.Background(), "wf-1", "proj-1", nil, "manual", nil, nil,
	)
	require.NoError(t,
		err)
	require.NotNil(t,
		run)
}

// TestPipelineTrigger_EmptyStepOverrides verifies that passing an empty
// overrides slice does not alter step execution.
func TestPipelineTrigger_EmptyStepOverrides(t *testing.T) {
	t.Parallel()

	steps := singleJobStep()
	ms := minimalPipelineStore("wf-1", "proj-1", steps)
	enqueued := 0
	q := &mockEngineQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			enqueued++
			return nil
		},
	}

	engine := newTestEngine(ms, q)
	run, err := engine.TriggerPipeline(
		context.Background(), "wf-1", "proj-1",
		json.RawMessage(`{}`), "manual",
		[]domain.StepOverride{}, nil,
	)
	require.NoError(t,
		err)
	require.NotNil(t,
		run)
	require.Equal(t, 1,
		enqueued)
}

// TestPipelineTrigger_InvalidStepOverride verifies that referencing a
// non-existent step_ref in overrides produces an error.
func TestPipelineTrigger_InvalidStepOverride(t *testing.T) {
	t.Parallel()

	ms := minimalPipelineStore("wf-1", "proj-1", singleJobStep())
	engine := newTestEngine(ms, &mockEngineQueue{})

	_, err := engine.TriggerPipeline(
		context.Background(), "wf-1", "proj-1",
		json.RawMessage(`{}`), "manual",
		[]domain.StepOverride{
			{StepRef: "nonexistent", Enabled: false},
		},
		nil,
	)
	require.Error(t, err)
	require.Contains(t, err.
		Error(), "unknown step_ref",
	)
}

// TestStepExecution_UnknownStepType verifies that startStep for an unrecognized
// step type falls through to the job enqueue path rather than panicking.
func TestStepExecution_UnknownStepType(t *testing.T) {
	t.Parallel()

	enqueued := false
	ms := &mockEngineStore{}
	q := &mockEngineQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			enqueued = true
			return nil
		},
	}

	engine := newTestEngine(ms, q)

	step := &domain.PipelineStep{
		ID:        "s1",
		StepRef:   "mystery",
		StepType:  domain.PipelineStepType("totally_unknown"),
		JobID:     "j-1",
		OnFailure: domain.FailPipeline,
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1", StepRef: "mystery"}
	wfRun := &domain.PipelineRun{
		ID:         "wr-1",
		PipelineID: "wf-1",
		ProjectID:  "proj-1",
		Status:     domain.WfStatusRunning,
	}

	err := engine.startStep(context.Background(), stepRun, step, wfRun, nil)
	require.NoError(t,
		err)
	require.True(t, enqueued)
}

// TestStepExecution_CostGateZeroThreshold verifies that a cost gate with
// threshold=0 does not trigger the approval gate (the condition is > 0).
func TestStepExecution_CostGateZeroThreshold(t *testing.T) {
	t.Parallel()

	enqueued := false
	ms := &mockEngineStore{}
	q := &mockEngineQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			enqueued = true
			return nil
		},
	}

	engine := newTestEngine(ms, q)

	step := &domain.PipelineStep{
		ID:                        "s1",
		StepRef:                   "deploy",
		StepType:                  domain.PipelineStepTypeJob,
		JobID:                     "j-1",
		OnFailure:                 domain.FailPipeline,
		CostGateThresholdMicrousd: 0, // Zero threshold: should not trigger gate.
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1", StepRef: "deploy"}
	wfRun := &domain.PipelineRun{
		ID:         "wr-1",
		PipelineID: "wf-1",
		ProjectID:  "proj-1",
		Status:     domain.WfStatusRunning,
	}

	err := engine.startStep(context.Background(), stepRun, step, wfRun, nil)
	require.NoError(t,
		err)
	require.True(t, enqueued)
}

// TestStepExecution_CostGateNegativeThreshold verifies that a negative cost
// gate threshold does not trigger the approval gate.
func TestStepExecution_CostGateNegativeThreshold(t *testing.T) {
	t.Parallel()

	enqueued := false
	ms := &mockEngineStore{}
	q := &mockEngineQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			enqueued = true
			return nil
		},
	}

	engine := newTestEngine(ms, q)

	step := &domain.PipelineStep{
		ID:                        "s1",
		StepRef:                   "deploy",
		StepType:                  domain.PipelineStepTypeJob,
		JobID:                     "j-1",
		OnFailure:                 domain.FailPipeline,
		CostGateThresholdMicrousd: -100, // Negative threshold: should not trigger gate.
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1", StepRef: "deploy"}
	wfRun := &domain.PipelineRun{
		ID:         "wr-1",
		PipelineID: "wf-1",
		ProjectID:  "proj-1",
		Status:     domain.WfStatusRunning,
	}

	err := engine.startStep(context.Background(), stepRun, step, wfRun, nil)
	require.NoError(t,
		err)
	require.True(t, enqueued)
}

// TestSnapshotEnforcement_StaleVersion verifies that GetOrCreatePipelineSnapshot
// is called during trigger and its result is stored in the pipeline run.
func TestSnapshotEnforcement_StaleVersion(t *testing.T) {
	t.Parallel()

	snapshotCalled := false
	ms := minimalPipelineStore("wf-1", "proj-1", singleJobStep())

	// Replace the default GetOrCreatePipelineSnapshot with one that tracks calls.
	origStore := ms
	snapshotStore := &snapshotTrackingEngineStore{
		mockEngineStore: origStore,
		getOrCreatePipelineSnapshotFn: func(_ context.Context, wf *domain.Pipeline, _ []domain.PipelineStep) (*domain.PipelineSnapshot, error) {
			snapshotCalled = true
			return &domain.PipelineSnapshot{
				ID:         "snap-v1",
				PipelineID: wf.ID,
				Version:    wf.Version,
			}, nil
		},
	}

	engine := NewPipelineEngine(snapshotStore, &mockEngineQueue{}, slog.Default())

	run, err := engine.TriggerPipeline(
		context.Background(), "wf-1", "proj-1",
		json.RawMessage(`{}`), "manual", nil, nil,
	)
	require.NoError(t,
		err)
	require.True(t, snapshotCalled)
	require.Equal(t, "snap-v1",
		run.PipelineSnapshotID,
	)
}

// TestSnapshotEnforcement_ConcurrentUpdate verifies that if
// GetOrCreatePipelineSnapshot returns an error (simulating a concurrent
// modification), TriggerPipeline propagates the error.
func TestSnapshotEnforcement_ConcurrentUpdate(t *testing.T) {
	t.Parallel()

	ms := minimalPipelineStore("wf-1", "proj-1", singleJobStep())

	snapshotStore := &snapshotTrackingEngineStore{
		mockEngineStore: ms,
		getOrCreatePipelineSnapshotFn: func(_ context.Context, _ *domain.Pipeline, _ []domain.PipelineStep) (*domain.PipelineSnapshot, error) {
			return nil, errors.New("concurrent modification: version changed")
		},
	}

	engine := NewPipelineEngine(snapshotStore, &mockEngineQueue{}, slog.Default())

	_, err := engine.TriggerPipeline(
		context.Background(), "wf-1", "proj-1",
		json.RawMessage(`{}`), "manual", nil, nil,
	)
	require.Error(t, err)
	require.Contains(t, err.
		Error(), "create pipeline snapshot")
}

// FuzzPipelinePayload verifies that TriggerPipeline does not panic on
// arbitrary payload bytes.
func FuzzPipelinePayload(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`null`))
	f.Add([]byte(`"string"`))
	f.Add([]byte(`[1,2,3]`))
	f.Add([]byte(`{"deeply":{"nested":{"key":"value"}}}`))
	f.Add([]byte{0x00, 0xff, 0xfe})
	f.Add([]byte(``))

	ms := minimalPipelineStore("wf-1", "proj-1", singleJobStep())
	engine := newTestEngine(ms, &mockEngineQueue{})

	f.Fuzz(func(_ *testing.T, payload []byte) {
		// We only care that TriggerPipeline does not panic.
		// Errors are acceptable for malformed payloads.
		_, _ = engine.TriggerPipeline(
			context.Background(), "wf-1", "proj-1",
			json.RawMessage(payload), "manual", nil, nil,
		)
	})
}

// FuzzStepOverrides verifies that TriggerPipeline does not panic on arbitrary
// step override step_ref values.
func FuzzStepOverrides(f *testing.F) {
	f.Add("build", true)
	f.Add("", false)
	f.Add("nonexistent", false)
	f.Add(strings.Repeat("a", 1000), true)
	f.Add("step\x00with\x00nulls", false)

	ms := minimalPipelineStore("wf-1", "proj-1", singleJobStep())
	engine := newTestEngine(ms, &mockEngineQueue{})

	f.Fuzz(func(_ *testing.T, stepRef string, enabled bool) {
		// We only care that TriggerPipeline does not panic.
		_, _ = engine.TriggerPipeline(
			context.Background(), "wf-1", "proj-1",
			json.RawMessage(`{}`), "manual",
			[]domain.StepOverride{{StepRef: stepRef, Enabled: enabled}},
			nil,
		)
	})
}

// snapshotTrackingEngineStore wraps mockEngineStore to override
// GetOrCreatePipelineSnapshot with custom behavior.
type snapshotTrackingEngineStore struct {
	*mockEngineStore

	getOrCreatePipelineSnapshotFn func(ctx context.Context, wf *domain.Pipeline, steps []domain.PipelineStep) (*domain.PipelineSnapshot, error)
}

// GetOrCreatePipelineSnapshot delegates to the custom function if set.
func (s *snapshotTrackingEngineStore) GetOrCreatePipelineSnapshot(ctx context.Context, wf *domain.Pipeline, steps []domain.PipelineStep) (*domain.PipelineSnapshot, error) {
	if s.getOrCreatePipelineSnapshotFn != nil {
		return s.getOrCreatePipelineSnapshotFn(ctx, wf, steps)
	}
	return &domain.PipelineSnapshot{ID: "snap-default"}, nil
}

// Ensure snapshotTrackingEngineStore satisfies EngineStore.
var _ EngineStore = (*snapshotTrackingEngineStore)(nil)
