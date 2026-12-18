package pipelines

import (
	"context"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// The undo store of the mock has no undo under way and records the runs whose undo was begun. The undo
// itself runs against the real store in undo_integration_test.go.

func (m *mockCallbackStore) BeginPipelineUndo(_ context.Context, _ store.ProjectScope, pipelineRunID string) (bool, error) {
	m.undosBegun = append(m.undosBegun, pipelineRunID)
	return true, nil
}

// BeginPipelineUndoOnFailure is for a pipeline that does not ask for an undo on failure.
func (m *mockCallbackStore) BeginPipelineUndoOnFailure(context.Context, store.ProjectScope, string) (bool, error) {
	return false, nil
}

func (m *mockCallbackStore) WakePipelineUndo(context.Context, store.ProjectScope, string, time.Duration) error {
	return nil
}

func (m *mockCallbackStore) EndPipelineUndo(context.Context, store.ProjectScope, string, domain.UndoState) error {
	return nil
}

func (m *mockCallbackStore) CancelIdleJobRunsByPipelineRun(context.Context, store.ProjectScope, string, time.Time, string) (int64, error) {
	return 0, nil
}

func (m *mockCallbackStore) ListUndoStepWork(context.Context, store.ProjectScope, string) ([]store.UndoStepWork, error) {
	return nil, nil
}

func (m *mockCallbackStore) CreateUndoSteps(context.Context, store.ProjectScope, []domain.CompensationRun, map[string]store.ValueOwner) error {
	return nil
}

func (m *mockCallbackStore) SettleUndoSteps(context.Context, store.ProjectScope, string) error {
	return nil
}

func (m *mockCallbackStore) StartUndoSteps(context.Context, store.ProjectScope, []string, []string) error {
	return nil
}

func (m *mockCallbackStore) FailUndoStep(context.Context, store.ProjectScope, string, string) error {
	return nil
}

func (m *mockCallbackStore) ListUndoSteps(context.Context, store.ProjectScope, string) ([]domain.CompensationRun, error) {
	return nil, nil
}

func (m *mockCallbackStore) HasPipelineRetry(context.Context, store.ProjectScope, string) (bool, error) {
	return false, nil
}

func (m *mockCallbackStore) StartRunsHeldByUndo(context.Context, store.ProjectScope, string) ([]string, error) {
	return nil, nil
}
