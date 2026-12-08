package workflow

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

func (m *mockEngineStore) GetWorkflowScoped(ctx context.Context, _ store.ProjectScope, id string) (*domain.Workflow, error) {
	return m.GetWorkflow(ctx, id)
}

func (m *mockEngineStore) GetWorkflowVersionScoped(ctx context.Context, _ store.ProjectScope, workflowID string, version int) (*domain.WorkflowVersion, error) {
	return m.GetWorkflowVersion(ctx, workflowID, version)
}

func (m *mockEngineStore) ListStepsByWorkflowVersionScoped(ctx context.Context, _ store.ProjectScope, workflowID string, version int) ([]domain.WorkflowStep, error) {
	return m.ListStepsByWorkflowVersion(ctx, workflowID, version)
}

func (m *mockEngineStore) CountRunningWorkflowRunsScoped(ctx context.Context, _ store.ProjectScope, workflowID string) (int, error) {
	return m.CountRunningWorkflowRuns(ctx, workflowID)
}

func (m *mockEngineStore) GetStepOutputsScoped(ctx context.Context, _ store.ProjectScope, workflowRunID string, stepRefs []string) (map[string]json.RawMessage, error) {
	return m.GetStepOutputs(ctx, workflowRunID, stepRefs)
}

func (m *mockEngineStore) GetWorkflowRunScoped(ctx context.Context, _ store.ProjectScope, id string) (*domain.WorkflowRun, error) {
	return m.GetWorkflowRun(ctx, id)
}

func (m *mockEngineStore) ListStepRunsByWorkflowRunScoped(ctx context.Context, _ store.ProjectScope, workflowRunID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowStepRun, error) {
	return m.ListStepRunsByWorkflowRun(ctx, workflowRunID, limit, cursor)
}

func (m *mockEngineStore) GetWorkflowRunsByParentScoped(ctx context.Context, _ store.ProjectScope, parentWorkflowRunID string) ([]domain.WorkflowRun, error) {
	return m.GetWorkflowRunsByParent(ctx, parentWorkflowRunID)
}

func (m *mockEngineStore) GetJobCostEstimateScoped(ctx context.Context, _ store.ProjectScope, jobID string) (*domain.JobCostEstimate, error) {
	return m.GetJobCostEstimate(ctx, jobID)
}

func (m *mockEngineStore) ListEnabledNotificationChannelsScoped(ctx context.Context, scope store.ProjectScope) ([]domain.NotificationChannel, error) {
	return m.ListEnabledNotificationChannels(ctx, scope.ProjectID())
}

func (m *mockCallbackStore) ListUncountedStepRunsScoped(ctx context.Context, _ store.ProjectScope, workflowRunID string) ([]domain.WorkflowStepRun, error) {
	return m.ListUncountedStepRuns(ctx, workflowRunID)
}

func (m *mockCallbackStore) GetWorkflowRunScoped(ctx context.Context, _ store.ProjectScope, id string) (*domain.WorkflowRun, error) {
	return m.GetWorkflowRun(ctx, id)
}

func (m *mockCallbackStore) GetWorkflowStepRunScoped(ctx context.Context, _ store.ProjectScope, id string) (*domain.WorkflowStepRun, error) {
	return m.GetWorkflowStepRun(ctx, id)
}

func (m *mockCallbackStore) ListStepRunsByWorkflowRunScoped(ctx context.Context, _ store.ProjectScope, workflowRunID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowStepRun, error) {
	return m.ListStepRunsByWorkflowRun(ctx, workflowRunID, limit, cursor)
}

func (m *mockCallbackStore) ListRunnableStepRunsByWorkflowRunScoped(ctx context.Context, _ store.ProjectScope, workflowRunID string, limit int) ([]domain.WorkflowStepRun, error) {
	return m.ListRunnableStepRunsByWorkflowRun(ctx, workflowRunID, limit)
}

func (m *mockCallbackStore) ListRunningStepRunsByWorkflowRunScoped(ctx context.Context, _ store.ProjectScope, workflowRunID string, limit int) ([]domain.WorkflowStepRun, error) {
	return m.ListRunningStepRunsByWorkflowRun(ctx, workflowRunID, limit)
}

func (m *mockCallbackStore) ListStepRunStatusesByWorkflowRunScoped(ctx context.Context, _ store.ProjectScope, workflowRunID string) (map[string]domain.StepRunStatus, error) {
	return m.ListStepRunStatusesByWorkflowRun(ctx, workflowRunID)
}

func (m *mockCallbackStore) CountNonTerminalStepRunsScoped(ctx context.Context, _ store.ProjectScope, workflowRunID string) (int, error) {
	return m.CountNonTerminalStepRuns(ctx, workflowRunID)
}

func (m *mockCallbackStore) ListFailedStepRunRefsScoped(ctx context.Context, _ store.ProjectScope, workflowRunID string) ([]string, error) {
	return m.ListFailedStepRunRefs(ctx, workflowRunID)
}

func (m *mockCallbackStore) GetStepOutputsScoped(ctx context.Context, _ store.ProjectScope, workflowRunID string, stepRefs []string) (map[string]json.RawMessage, error) {
	return m.GetStepOutputs(ctx, workflowRunID, stepRefs)
}

func (m *mockCallbackStore) ListStepsByWorkflowVersionScoped(ctx context.Context, _ store.ProjectScope, workflowID string, version int) ([]domain.WorkflowStep, error) {
	return m.ListStepsByWorkflowVersion(ctx, workflowID, version)
}

func (m *mockCallbackStore) GetWorkflowScoped(ctx context.Context, _ store.ProjectScope, id string) (*domain.Workflow, error) {
	return m.GetWorkflow(ctx, id)
}

func (m *mockCallbackStore) GetStepRunByWorkflowRunAndRefScoped(ctx context.Context, _ store.ProjectScope, workflowRunID, stepRef string) (*domain.WorkflowStepRun, error) {
	return m.GetStepRunByWorkflowRunAndRef(ctx, workflowRunID, stepRef)
}

func (m *mockCallbackStore) GetWorkflowStepApprovalByStepRunIDScoped(ctx context.Context, _ store.ProjectScope, stepRunID string) (*domain.WorkflowStepApproval, error) {
	return m.GetWorkflowStepApprovalByStepRunID(ctx, stepRunID)
}

func (m *mockCallbackStore) GetWorkflowRunsByParentScoped(ctx context.Context, _ store.ProjectScope, parentWorkflowRunID string) ([]domain.WorkflowRun, error) {
	return m.GetWorkflowRunsByParent(ctx, parentWorkflowRunID)
}

func (m *mockCallbackStore) GetEventTriggerByStepRunIDScoped(ctx context.Context, _ store.ProjectScope, stepRunID string) (*domain.EventTrigger, error) {
	return m.GetEventTriggerByStepRunID(ctx, stepRunID)
}

func (m *mockCallbackStore) GetEventTriggerByEventKeyScoped(ctx context.Context, scope store.ProjectScope, eventKey string) (*domain.EventTrigger, error) {
	return m.GetEventTriggerByEventKeyForProject(ctx, eventKey, scope.ProjectID())
}

func (m *mockCallbackStore) GetWorkflowSnapshotScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.WorkflowSnapshot, error) {
	return m.GetWorkflowSnapshot(ctx, scope.ProjectID(), id)
}

func (m *mockCallbackStore) CountIncompleteCompensationRunsScoped(ctx context.Context, _ store.ProjectScope, workflowRunID string) (int, error) {
	return m.CountIncompleteCompensationRuns(ctx, workflowRunID)
}

func (m *mockStageNotifierStore) ListEnabledNotificationChannelsScoped(ctx context.Context, scope store.ProjectScope) ([]domain.NotificationChannel, error) {
	return m.ListEnabledNotificationChannels(ctx, scope.ProjectID())
}

func (m *mockCallbackStore) GetWorkflowStepCompletionSummaryScoped(ctx context.Context, _ store.ProjectScope, workflowRunID string) (store.WorkflowStepCompletionSummary, error) {
	return m.GetWorkflowStepCompletionSummary(ctx, workflowRunID)
}

// defaultTestRun is the run a mock store answers with for a test that does not care which run it is.
func defaultTestRun(_ context.Context, id string) (*domain.WorkflowRun, error) {
	return &domain.WorkflowRun{ID: id, ProjectID: "proj-1", WorkflowID: "wf-1", WorkflowVersion: 1, Status: domain.WfStatusRunning}, nil
}
