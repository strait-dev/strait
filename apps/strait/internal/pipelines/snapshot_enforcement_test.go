//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package pipelines

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestLoadStepDefinitions_WithSnapshot(t *testing.T) {
	t.Parallel()

	snapshotSteps := []domain.PipelineStep{
		{ID: "snap-s1", StepRef: "build", JobID: "j1", OnFailure: domain.FailPipeline, StepType: domain.PipelineStepTypeJob},
		{ID: "snap-s2", StepRef: "deploy", JobID: "j2", DependsOn: []string{"build"}, OnFailure: domain.Continue, StepType: domain.PipelineStepTypeJob},
	}
	def := domain.PipelineSnapshotDefinition{
		Pipeline: domain.PipelineSnapshotMeta{ID: "wf-1"},
		Steps:    snapshotSteps,
	}
	defJSON, _ := json.Marshal(def)

	ms := &mockCallbackStore{
		getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{
				ProjectID:          "proj-1",
				ID:                 id,
				PipelineID:         "wf-1",
				PipelineVersion:    1,
				PipelineSnapshotID: "snap-123",
				Status:             domain.WfStatusRunning,
			}, nil
		},
	}

	// Override GetPipelineSnapshot on the store mock to return our snapshot.
	origGetSnapshot := ms.GetPipelineSnapshot
	_ = origGetSnapshot
	// We need a custom mock: extend the callback store.
	snapshotStore := &snapshotMockCallbackStore{
		mockCallbackStore: ms,
		getPipelineSnapshotFn: func(_ context.Context, _, id string) (*domain.PipelineSnapshot, error) {
			require.Equal(t, "snap-123",
				id)

			return &domain.PipelineSnapshot{
				ID:         "snap-123",
				PipelineID: "wf-1",
				Definition: defJSON,
			}, nil
		},
	}

	cb := NewStepCallback(snapshotStore, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
	wfRun := &domain.PipelineRun{
		ProjectID:          "proj-1",
		ID:                 "wr-1",
		PipelineID:         "wf-1",
		PipelineVersion:    1,
		PipelineSnapshotID: "snap-123",
	}

	steps, err := cb.loadStepDefinitions(context.Background(), wfRun)
	require.NoError(t,
		err)
	require.Len(t, steps,
		2)
	assert.False(t, steps[0].StepRef !=
		"build" ||
		steps[1].StepRef !=
			"deploy")
}

func TestLoadStepDefinitions_WithoutSnapshot_FallsBackToLiveTable(t *testing.T) {
	t.Parallel()

	liveSteps := []domain.PipelineStep{
		{ID: "live-s1", StepRef: "test", JobID: "j1", OnFailure: domain.FailPipeline, StepType: domain.PipelineStepTypeJob},
	}

	ms := &mockCallbackStore{
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return liveSteps, nil
		},
	}

	cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
	wfRun := &domain.PipelineRun{
		ProjectID:          "proj-1",
		ID:                 "wr-2",
		PipelineID:         "wf-1",
		PipelineVersion:    1,
		PipelineSnapshotID: "", // No snapshot.
	}

	steps, err := cb.loadStepDefinitions(context.Background(), wfRun)
	require.NoError(t,
		err)
	require.Len(t, steps,
		1)
	assert.Equal(t, "test",
		steps[0].StepRef,
	)
}

func TestLoadStepDefinitions_SnapshotNotFound_FallsBackToLiveTable(t *testing.T) {
	t.Parallel()

	liveSteps := []domain.PipelineStep{
		{ID: "live-s1", StepRef: "fallback", StepType: domain.PipelineStepTypeJob},
	}

	snapshotStore := &snapshotMockCallbackStore{
		mockCallbackStore: &mockCallbackStore{
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return liveSteps, nil
			},
		},
		getPipelineSnapshotFn: func(_ context.Context, _, _ string) (*domain.PipelineSnapshot, error) {
			return nil, nil // Not found.
		},
	}

	cb := NewStepCallback(snapshotStore, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
	wfRun := &domain.PipelineRun{
		ProjectID:          "proj-1",
		ID:                 "wr-3",
		PipelineID:         "wf-1",
		PipelineVersion:    1,
		PipelineSnapshotID: "snap-missing",
	}

	steps, err := cb.loadStepDefinitions(context.Background(), wfRun)
	require.NoError(t,
		err)
	assert.Len(t, steps, 1)
	assert.Equal(t, "fallback", steps[0].StepRef)
}

func TestLoadStepDefinitions_SnapshotPreservesAllFields(t *testing.T) {
	t.Parallel()

	step := domain.PipelineStep{
		ID:                    "ws-1",
		PipelineID:            "wf-1",
		JobID:                 "j-1",
		StepRef:               "step-a",
		DependsOn:             []string{"step-0"},
		Condition:             json.RawMessage(`{"op":"eq"}`),
		OnFailure:             domain.SkipDependents,
		Payload:               json.RawMessage(`{"x":1}`),
		StepType:              domain.PipelineStepTypeJob,
		RetryMaxAttempts:      5,
		RetryBackoff:          domain.RetryBackoffExponential,
		RetryInitialDelaySecs: 10,
		RetryMaxDelaySecs:     300,
		TimeoutSecsOverride:   120,
		OutputTransform:       "$.data",
		ConcurrencyKey:        "ck",
		ResourceClass:         "large",
		EventKey:              "ek",
		EventEmitKey:          "eek",
	}

	def := domain.PipelineSnapshotDefinition{
		Pipeline: domain.PipelineSnapshotMeta{ID: "wf-1"},
		Steps:    []domain.PipelineStep{step},
	}
	defJSON, _ := json.Marshal(def)

	snapshotStore := &snapshotMockCallbackStore{
		mockCallbackStore: &mockCallbackStore{},
		getPipelineSnapshotFn: func(_ context.Context, _, _ string) (*domain.PipelineSnapshot, error) {
			return &domain.PipelineSnapshot{ID: "snap-1", Definition: defJSON}, nil
		},
	}

	cb := NewStepCallback(snapshotStore, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
	wfRun := &domain.PipelineRun{
		ProjectID:          "proj-1",
		ID:                 "wr-x",
		PipelineID:         "wf-1",
		PipelineSnapshotID: "snap-1",
	}

	steps, err := cb.loadStepDefinitions(context.Background(), wfRun)
	require.NoError(t,
		err)

	got := steps[0]
	assert.Equal(t, 5,
		got.RetryMaxAttempts,
	)
	assert.Equal(t, 120,
		got.TimeoutSecsOverride,
	)
	assert.JSONEq(t, `{"op":"eq"}`,
		string(got.Condition))
	assert.Equal(t, `{"x":1}`,
		string(got.
			Payload))
	assert.Equal(t, domain.
		SkipDependents,
		got.OnFailure,
	)
	assert.Equal(t, "$.data",
		got.OutputTransform,
	)
	assert.Equal(t, "ck",
		got.ConcurrencyKey,
	)
}

func TestLoadWfCtx_UsesSnapshotSteps(t *testing.T) {
	t.Parallel()

	snapshotSteps := []domain.PipelineStep{
		{StepRef: "snap-step", OnFailure: domain.Continue, StepType: domain.PipelineStepTypeJob},
	}
	def := domain.PipelineSnapshotDefinition{Steps: snapshotSteps}
	defJSON, _ := json.Marshal(def)

	snapshotStore := &snapshotMockCallbackStore{
		mockCallbackStore: &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{
					ProjectID:          "proj-1",
					ID:                 "wr-1",
					PipelineID:         "wf-1",
					PipelineSnapshotID: "snap-1",
					Status:             domain.WfStatusRunning,
				}, nil
			},
			// This should NOT be called when snapshot is available.
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				require.Fail(t,

					"ListStepsByPipelineVersion should not be called when snapshot is available")
				return nil, nil
			},
		},
		getPipelineSnapshotFn: func(_ context.Context, _, _ string) (*domain.PipelineSnapshot, error) {
			return &domain.PipelineSnapshot{ID: "snap-1", Definition: defJSON}, nil
		},
	}

	cb := NewStepCallback(snapshotStore, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
	wc, err := cb.loadWfCtx(context.Background(), "wr-1")
	require.NoError(t,
		err)
	assert.Len(t, wc.steps, 1)
	assert.Equal(t, "snap-step", wc.steps[0].StepRef)

	if _, ok := wc.stepByRef["snap-step"]; !ok {
		assert.Fail(t,

			"stepByRef missing snap-step")
	}
}

// snapshotMockCallbackStore wraps mockCallbackStore and overrides GetPipelineSnapshot.
type snapshotMockCallbackStore struct {
	*mockCallbackStore

	getPipelineSnapshotFn func(ctx context.Context, projectID, id string) (*domain.PipelineSnapshot, error)
}

func (m *snapshotMockCallbackStore) GetPipelineSnapshot(ctx context.Context, projectID, id string) (*domain.PipelineSnapshot, error) {
	if m.getPipelineSnapshotFn != nil {
		return m.getPipelineSnapshotFn(ctx, projectID, id)
	}
	return nil, nil
}

func (m *snapshotMockCallbackStore) GetPipelineSnapshotScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.PipelineSnapshot, error) {
	return m.GetPipelineSnapshot(ctx, scope.ProjectID(), id)
}

// Ensure snapshotMockCallbackStore satisfies CallbackStore.
var _ CallbackStore = (*snapshotMockCallbackStore)(nil)

// Suppress unused import warnings.
var (
	_ = store.ErrRunNotFound
	_ = slog.Default
)
