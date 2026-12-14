//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package pipelines

import (
	"context"
	"time"

	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// The engine writes under the project of its run. The mocks take the project
// and keep the hooks the tests already set.

func (m *mockEngineStore) UpdatePipelineRunStatusScoped(ctx context.Context, _ storepkg.ProjectScope, id string, from, to domain.PipelineRunStatus, fields map[string]any) error {
	return m.UpdatePipelineRunStatus(ctx, id, from, to, fields)
}

func (m *mockEngineStore) UpdateStepRunStatusScoped(ctx context.Context, _ storepkg.ProjectScope, id string, status domain.StepRunStatus, fields map[string]any) error {
	return m.UpdateStepRunStatus(ctx, id, status, fields)
}

func (m *mockCallbackStore) UpdateStepRunStatusScoped(ctx context.Context, _ storepkg.ProjectScope, id string, status domain.StepRunStatus, fields map[string]any) error {
	return m.UpdateStepRunStatus(ctx, id, status, fields)
}

func (m *mockCallbackStore) UpdatePipelineRunStatusScoped(ctx context.Context, _ storepkg.ProjectScope, id string, from, to domain.PipelineRunStatus, fields map[string]any) error {
	return m.UpdatePipelineRunStatus(ctx, id, from, to, fields)
}

func (m *mockCallbackStore) CancelNonTerminalStepRunsScoped(ctx context.Context, _ storepkg.ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (int64, error) {
	return m.CancelNonTerminalStepRuns(ctx, pipelineRunID, finishedAt, reason)
}

func (m *mockEngineStore) ListPipelineEnvironmentIDs(ctx context.Context, scope storepkg.ProjectScope, pipelineID string, version int) ([]string, error) {
	if m.listPipelineEnvironmentIDsFn != nil {
		return m.listPipelineEnvironmentIDsFn(ctx, scope, pipelineID, version)
	}
	return nil, nil
}

func (m *mockCallbackStore) LockPipelineRunTreesScoped(ctx context.Context, _ storepkg.ProjectScope, ids []string) ([]domain.PipelineRun, error) {
	return m.LockPipelineRuns(ctx, ids)
}

func (m *mockCallbackStore) LockPipelineRunsOfJobRunsScoped(context.Context, storepkg.TenantScope, []string) error {
	return nil
}

func (m *mockCallbackStore) LockPipelineRunsOfBulkCancelScoped(context.Context, storepkg.TenantScope, storepkg.BulkCancelFilter) error {
	return nil
}

func (m *mockCallbackStore) BulkCancelRunsScoped(context.Context, storepkg.TenantScope, []string, time.Time, string) ([]storepkg.BulkCancelResult, error) {
	return nil, nil
}

func (m *mockCallbackStore) BulkCancelByFilterScoped(context.Context, storepkg.TenantScope, storepkg.BulkCancelFilter, time.Time, string) ([]string, error) {
	return nil, nil
}

func (m *mockCallbackStore) GetRunsByIDsScoped(context.Context, storepkg.TenantScope, []string) (map[string]*domain.JobRun, error) {
	return nil, nil
}

func (m *mockCallbackStore) ListCanceledStepJobIDsScoped(context.Context, storepkg.ProjectScope, string) ([]string, error) {
	return nil, nil
}

func (m *mockCallbackStore) CancelJobRunsByPipelineRunScoped(context.Context, storepkg.ProjectScope, string, time.Time, string) (int64, error) {
	return 0, nil
}

func (m *mockCallbackStore) CancelEventTriggersByPipelineRunScoped(context.Context, storepkg.TenantScope, string) (int64, error) {
	return 0, nil
}
