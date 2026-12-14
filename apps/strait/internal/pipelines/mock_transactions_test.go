package pipelines

import (
	"context"
	"encoding/json"
	"errors"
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

func (m *mockEngineStore) MarkApprovalStepWaiting(ctx context.Context, stepRunID string, startedAt time.Time, approval *domain.PipelineStepApproval) error {
	if err := m.UpdateStepRunStatus(ctx, stepRunID, domain.StepWaiting, map[string]any{"started_at": startedAt}); err != nil {
		return err
	}
	return m.CreatePipelineStepApproval(ctx, approval)
}

func (m *mockCallbackStore) RunInTx(ctx context.Context, fn func(context.Context, *storepkg.Queries) error) error {
	return fn(ctx, nil)
}

func (m *mockCallbackStore) CreatePipelineStepDecisions(ctx context.Context, decisions []*domain.PipelineStepDecision) error {
	for _, decision := range decisions {
		if err := m.CreatePipelineStepDecision(ctx, decision); err != nil {
			return err
		}
	}
	return nil
}

func (m *mockCallbackStore) LockPipelineStepsByJobRunIDs(context.Context, []string) ([]domain.PipelineRun, []domain.PipelineStepRun, error) {
	return nil, nil, m.lockStepsErr
}

func (m *mockCallbackStore) ReceiveEventsAndCompleteSteps(context.Context, storepkg.TenantScope, []storepkg.EventStepWait, json.RawMessage, time.Time, string) ([]storepkg.EventStepWait, error) {
	return nil, nil
}

func (m *mockCallbackStore) RetryStepAdvances(context.Context, []string, int, string, time.Duration) error {
	return nil
}

func (m *mockCallbackStore) CompleteFinishedPipelineRuns(context.Context, storepkg.ProjectScope, []storepkg.PipelineRunHeld, time.Time) ([]string, error) {
	return nil, nil
}

func (m *mockCallbackStore) ListRunsWithSatisfiedDependencies(ctx context.Context, runs []domain.JobRun) ([]string, error) {
	var satisfied []string
	var failed []error
	for i := range runs {
		ok, err := m.AreJobDependenciesSatisfied(ctx, &runs[i])
		if err != nil {
			failed = append(failed, err)
			continue
		}
		if ok {
			satisfied = append(satisfied, runs[i].ID)
		}
	}
	return satisfied, errors.Join(failed...)
}
