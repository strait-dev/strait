//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package workflow

import (
	"context"
	"time"

	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// The engine writes under the project of its run. The mocks take the project
// and keep the hooks the tests already set.

func (m *mockEngineStore) UpdateWorkflowRunStatusScoped(ctx context.Context, _ storepkg.ProjectScope, id string, from, to domain.WorkflowRunStatus, fields map[string]any) error {
	return m.UpdateWorkflowRunStatus(ctx, id, from, to, fields)
}

func (m *mockEngineStore) UpdateStepRunStatusScoped(ctx context.Context, _ storepkg.ProjectScope, id string, status domain.StepRunStatus, fields map[string]any) error {
	return m.UpdateStepRunStatus(ctx, id, status, fields)
}

func (m *mockCallbackStore) UpdateStepRunStatusScoped(ctx context.Context, _ storepkg.ProjectScope, id string, status domain.StepRunStatus, fields map[string]any) error {
	return m.UpdateStepRunStatus(ctx, id, status, fields)
}

func (m *mockCallbackStore) UpdateWorkflowRunStatusScoped(ctx context.Context, _ storepkg.ProjectScope, id string, from, to domain.WorkflowRunStatus, fields map[string]any) error {
	return m.UpdateWorkflowRunStatus(ctx, id, from, to, fields)
}

func (m *mockCallbackStore) CancelNonTerminalStepRunsScoped(ctx context.Context, _ storepkg.ProjectScope, workflowRunID string, finishedAt time.Time, reason string) (int64, error) {
	return m.CancelNonTerminalStepRuns(ctx, workflowRunID, finishedAt, reason)
}

func (m *mockEngineStore) ListWorkflowEnvironmentIDs(ctx context.Context, scope storepkg.ProjectScope, workflowID string, version int) ([]string, error) {
	if m.listWorkflowEnvironmentIDsFn != nil {
		return m.listWorkflowEnvironmentIDsFn(ctx, scope, workflowID, version)
	}
	return nil, nil
}

func (m *mockCallbackStore) LockWorkflowRunTreesScoped(ctx context.Context, _ storepkg.ProjectScope, ids []string) ([]domain.WorkflowRun, error) {
	return m.LockWorkflowRuns(ctx, ids)
}

func (m *mockCallbackStore) LockWorkflowRunsOfJobRunsScoped(context.Context, storepkg.TenantScope, []string) error {
	return nil
}

func (m *mockCallbackStore) LockWorkflowRunsOfBulkCancelScoped(context.Context, storepkg.TenantScope, storepkg.BulkCancelFilter) error {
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

func (m *mockCallbackStore) CancelJobRunsByWorkflowRunScoped(context.Context, storepkg.ProjectScope, string, time.Time, string) (int64, error) {
	return 0, nil
}

func (m *mockCallbackStore) CancelEventTriggersByWorkflowRunScoped(context.Context, storepkg.TenantScope, string) (int64, error) {
	return 0, nil
}
