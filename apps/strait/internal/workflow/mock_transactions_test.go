package workflow

import (
	"context"
	"encoding/json"
	"time"

	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// The mocks run a transaction without queries, so a transition keeps writing
// through the mock. Atomicity is proven against Postgres by the integration
// tests.

func (m *mockEngineStore) RunInTx(ctx context.Context, fn func(context.Context, *storepkg.Queries) error) error {
	return fn(ctx, nil)
}

func (m *mockEngineStore) MarkApprovalStepWaiting(ctx context.Context, stepRunID string, startedAt time.Time, approval *domain.WorkflowStepApproval) error {
	if err := m.UpdateStepRunStatus(ctx, stepRunID, domain.StepWaiting, map[string]any{"started_at": startedAt}); err != nil {
		return err
	}
	return m.CreateWorkflowStepApproval(ctx, approval)
}

func (m *mockCallbackStore) RunInTx(ctx context.Context, fn func(context.Context, *storepkg.Queries) error) error {
	return fn(ctx, nil)
}

func (m *mockCallbackStore) CreateWorkflowStepDecisions(ctx context.Context, decisions []*domain.WorkflowStepDecision) error {
	for _, decision := range decisions {
		if err := m.CreateWorkflowStepDecision(ctx, decision); err != nil {
			return err
		}
	}
	return nil
}

func (m *mockCallbackStore) LockWorkflowStepsByJobRunIDs(context.Context, []string) ([]domain.WorkflowRun, []domain.WorkflowStepRun, error) {
	return nil, nil, nil
}

func (m *mockCallbackStore) ReceiveEventsAndCompleteSteps(context.Context, storepkg.TenantScope, []storepkg.EventStepWait, json.RawMessage, time.Time, string) ([]storepkg.EventStepWait, error) {
	return nil, nil
}

func (m *mockCallbackStore) RetryStepAdvances(context.Context, []string, int, string, time.Duration) error {
	return nil
}

func (m *mockCallbackStore) CompleteFinishedWorkflowRuns(context.Context, storepkg.ProjectScope, []storepkg.WorkflowRunHeld, time.Time) ([]string, error) {
	return nil, nil
}
