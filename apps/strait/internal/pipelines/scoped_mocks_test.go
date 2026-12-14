package pipelines

import (
	"context"
	"encoding/json"

	"strait/internal/domain"
	"strait/internal/store"
)

// testProjectID is the project of the runs the unit tests build.
const testProjectID = "01890000-0000-7000-8000-0000000000aa"

// testScope is the scope of testProjectID.
func testScope() store.ProjectScope {
	scope, err := store.NewProjectScope(testProjectID)
	if err != nil {
		panic(err)
	}
	return scope
}

// The scoped reads of the mock stores answer from the same fields as the reads by id: a mock holds no
// other project's rows, so the scope picks nothing.

func (m *mockEngineStore) GetPipelineScoped(ctx context.Context, _ store.ProjectScope, id string) (*domain.Pipeline, error) {
	return m.GetPipeline(ctx, id)
}

func (m *mockEngineStore) GetPipelineVersionScoped(ctx context.Context, _ store.ProjectScope, pipelineID string, version int) (*domain.PipelineVersion, error) {
	return m.GetPipelineVersion(ctx, pipelineID, version)
}

func (m *mockEngineStore) ListStepsByPipelineVersionScoped(ctx context.Context, _ store.ProjectScope, pipelineID string, version int) ([]domain.PipelineStep, error) {
	return m.ListStepsByPipelineVersion(ctx, pipelineID, version)
}

func (m *mockEngineStore) CountRunningPipelineRunsScoped(ctx context.Context, _ store.ProjectScope, pipelineID string) (int, error) {
	return m.CountRunningPipelineRuns(ctx, pipelineID)
}

func (m *mockEngineStore) GetStepOutputsScoped(ctx context.Context, _ store.ProjectScope, pipelineRunID string, stepRefs []string) (map[string]json.RawMessage, error) {
	return m.GetStepOutputs(ctx, pipelineRunID, stepRefs)
}

func (m *mockEngineStore) GetPipelineRunScoped(ctx context.Context, _ store.ProjectScope, id string) (*domain.PipelineRun, error) {
	return m.GetPipelineRun(ctx, id)
}

func (m *mockEngineStore) ListStepRunsByPipelineRunScoped(ctx context.Context, _ store.TenantScope, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error) {
	return m.ListStepRunsByPipelineRun(ctx, pipelineRunID, limit, cursor)
}

func (m *mockEngineStore) GetPipelineRunsByParentScoped(ctx context.Context, _ store.ProjectScope, parentPipelineRunID string) ([]domain.PipelineRun, error) {
	return m.GetPipelineRunsByParent(ctx, parentPipelineRunID)
}

func (m *mockEngineStore) GetJobCostEstimateScoped(ctx context.Context, _ store.ProjectScope, jobID string) (*domain.JobCostEstimate, error) {
	return m.GetJobCostEstimate(ctx, jobID)
}

func (m *mockEngineStore) ListEnabledNotificationChannelsScoped(ctx context.Context, scope store.ProjectScope) ([]domain.NotificationChannel, error) {
	return m.ListEnabledNotificationChannels(ctx, scope.ProjectID())
}

func (m *mockCallbackStore) ListUncountedStepRunsScoped(ctx context.Context, _ store.ProjectScope, pipelineRunID string) ([]domain.PipelineStepRun, error) {
	return m.ListUncountedStepRuns(ctx, pipelineRunID)
}

func (m *mockCallbackStore) GetPipelineRunScoped(ctx context.Context, _ store.ProjectScope, id string) (*domain.PipelineRun, error) {
	return m.GetPipelineRun(ctx, id)
}

func (m *mockCallbackStore) GetPipelineStepRunScoped(ctx context.Context, _ store.ProjectScope, id string) (*domain.PipelineStepRun, error) {
	return m.GetPipelineStepRun(ctx, id)
}

func (m *mockCallbackStore) ListStepRunsByPipelineRunScoped(ctx context.Context, _ store.TenantScope, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error) {
	return m.ListStepRunsByPipelineRun(ctx, pipelineRunID, limit, cursor)
}

func (m *mockCallbackStore) ListRunnableStepRunsByPipelineRunScoped(ctx context.Context, _ store.ProjectScope, pipelineRunID string, limit int) ([]domain.PipelineStepRun, error) {
	return m.ListRunnableStepRunsByPipelineRun(ctx, pipelineRunID, limit)
}

func (m *mockCallbackStore) ListRunningStepRunsByPipelineRunScoped(ctx context.Context, _ store.ProjectScope, pipelineRunID string, limit int) ([]domain.PipelineStepRun, error) {
	return m.ListRunningStepRunsByPipelineRun(ctx, pipelineRunID, limit)
}

func (m *mockCallbackStore) ListStepRunStatusesByPipelineRunScoped(ctx context.Context, _ store.ProjectScope, pipelineRunID string) (map[string]domain.StepRunStatus, error) {
	return m.ListStepRunStatusesByPipelineRun(ctx, pipelineRunID)
}

func (m *mockCallbackStore) CountNonTerminalStepRunsScoped(ctx context.Context, _ store.ProjectScope, pipelineRunID string) (int, error) {
	return m.CountNonTerminalStepRuns(ctx, pipelineRunID)
}

func (m *mockCallbackStore) ListFailedStepRunRefsScoped(ctx context.Context, _ store.ProjectScope, pipelineRunID string) ([]string, error) {
	return m.ListFailedStepRunRefs(ctx, pipelineRunID)
}

func (m *mockCallbackStore) GetStepOutputsScoped(ctx context.Context, _ store.ProjectScope, pipelineRunID string, stepRefs []string) (map[string]json.RawMessage, error) {
	return m.GetStepOutputs(ctx, pipelineRunID, stepRefs)
}

func (m *mockCallbackStore) ListStepsByPipelineVersionScoped(ctx context.Context, _ store.ProjectScope, pipelineID string, version int) ([]domain.PipelineStep, error) {
	return m.ListStepsByPipelineVersion(ctx, pipelineID, version)
}

func (m *mockCallbackStore) GetPipelineScoped(ctx context.Context, _ store.ProjectScope, id string) (*domain.Pipeline, error) {
	return m.GetPipeline(ctx, id)
}

func (m *mockCallbackStore) GetStepRunByPipelineRunAndRefScoped(ctx context.Context, _ store.ProjectScope, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
	return m.GetStepRunByPipelineRunAndRef(ctx, pipelineRunID, stepRef)
}

func (m *mockCallbackStore) GetPipelineStepApprovalByStepRunIDScoped(ctx context.Context, _ store.ProjectScope, stepRunID string) (*domain.PipelineStepApproval, error) {
	return m.GetPipelineStepApprovalByStepRunID(ctx, stepRunID)
}

func (m *mockCallbackStore) GetPipelineRunsByParentScoped(ctx context.Context, _ store.ProjectScope, parentPipelineRunID string) ([]domain.PipelineRun, error) {
	return m.GetPipelineRunsByParent(ctx, parentPipelineRunID)
}

func (m *mockCallbackStore) GetEventTriggerByStepRunIDScoped(ctx context.Context, _ store.ProjectScope, stepRunID string) (*domain.EventTrigger, error) {
	return m.GetEventTriggerByStepRunID(ctx, stepRunID)
}

func (m *mockCallbackStore) GetEventTriggerByEventKeyScoped(ctx context.Context, scope store.ProjectScope, eventKey string) (*domain.EventTrigger, error) {
	return m.GetEventTriggerByEventKeyForProject(ctx, eventKey, scope.ProjectID())
}

func (m *mockCallbackStore) GetPipelineSnapshotScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.PipelineSnapshot, error) {
	return m.GetPipelineSnapshot(ctx, scope.ProjectID(), id)
}

func (m *mockCallbackStore) CountIncompleteCompensationRunsScoped(ctx context.Context, _ store.ProjectScope, pipelineRunID string) (int, error) {
	return m.CountIncompleteCompensationRuns(ctx, pipelineRunID)
}

func (m *mockStageNotifierStore) ListEnabledNotificationChannelsScoped(ctx context.Context, scope store.ProjectScope) ([]domain.NotificationChannel, error) {
	return m.ListEnabledNotificationChannels(ctx, scope.ProjectID())
}

func (m *mockCallbackStore) GetPipelineStepCompletionSummaryScoped(ctx context.Context, _ store.ProjectScope, pipelineRunID string) (store.PipelineStepCompletionSummary, error) {
	return m.GetPipelineStepCompletionSummary(ctx, pipelineRunID)
}

// defaultTestRun is the run a mock store answers with for a test that does not care which run it is.
func defaultTestRun(_ context.Context, id string) (*domain.PipelineRun, error) {
	return &domain.PipelineRun{ID: id, ProjectID: "proj-1", PipelineID: "wf-1", PipelineVersion: 1, Status: domain.WfStatusRunning}, nil
}
