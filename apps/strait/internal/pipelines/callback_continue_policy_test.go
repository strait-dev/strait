package pipelines

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestHandleFailedStep_Continue_CallsIncrementStepDepsIncludingFailed(t *testing.T) {
	t.Parallel()
	var includingFailedCalled bool
	ms := &mockCallbackStore{
		incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
			t.Fatal("IncrementStepDeps must not be called for OnFailure Continue")
			return nil, nil
		},
		incrementStepDepsIncludingFailedFn: func(_ context.Context, _, _ string) ([]depResult, error) {
			includingFailedCalled = true
			return nil, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "a", OnFailure: domain.Continue},
			}, nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-a", StepRef: "a", Status: domain.StepFailed},
			}, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
	}

	cb := newTestCallback(ms)
	stepRun := &domain.PipelineStepRun{ID: "sr-a", PipelineRunID: "wr-1", StepRef: "a", Status: domain.StepFailed}
	wc := testWfCtx(
		&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning},
		[]domain.PipelineStep{
			{StepRef: "a", OnFailure: domain.Continue},
			{StepRef: "b", DependsOn: []string{"a"}},
		},
	)
	require.NoError(t, cb.handleFailedStep(context.Background(), stepRun, wc))
	assert.True(t, includingFailedCalled)
}

func TestHandleFailedStep_FailPipeline_DoesNotCallIncrementStepDepsIncludingFailed(t *testing.T) {
	t.Parallel()
	ms := &mockCallbackStore{
		incrementStepDepsIncludingFailedFn: func(_ context.Context, _, _ string) ([]depResult, error) {
			t.Fatal("IncrementStepDepsIncludingFailed must not be called for OnFailure FailPipeline")
			return nil, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "a", OnFailure: domain.FailPipeline},
			}, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return nil, nil
		},
	}

	cb := newTestCallback(ms)
	stepRun := &domain.PipelineStepRun{ID: "sr-a", PipelineRunID: "wr-1", StepRef: "a", Status: domain.StepFailed, Error: "boom"}
	wc := testWfCtx(
		&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning},
		[]domain.PipelineStep{
			{StepRef: "a", OnFailure: domain.FailPipeline},
		},
	)
	require.NoError(t, cb.handleFailedStep(context.Background(), stepRun, wc))
}

func TestDependentStepReachableAfterContinuePolicy(t *testing.T) {
	t.Parallel()
	var capturedRunID, capturedStepRef string
	ms := &mockCallbackStore{
		incrementStepDepsIncludingFailedFn: func(_ context.Context, runID, stepRef string) ([]depResult, error) {
			capturedRunID = runID
			capturedStepRef = stepRef
			return []depResult{
				{StepRunID: "sr-b", StepRef: "b", DepsCompleted: 1, DepsRequired: 1},
			}, nil
		},
		incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
			t.Fatal("IncrementStepDeps must not be called for OnFailure Continue")
			return nil, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "a", OnFailure: domain.Continue},
				{StepRef: "b", DependsOn: []string{"a"}},
			}, nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-a", StepRef: "a", Status: domain.StepFailed},
				{ID: "sr-b", StepRef: "b", Status: domain.StepWaiting, DepsCompleted: 0, DepsRequired: 1},
			}, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
	}

	cb := newTestCallback(ms)
	stepRun := &domain.PipelineStepRun{ID: "sr-a", PipelineRunID: "wr-1", StepRef: "a", Status: domain.StepFailed}
	wc := testWfCtx(
		&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning},
		[]domain.PipelineStep{
			{StepRef: "a", OnFailure: domain.Continue},
			{StepRef: "b", DependsOn: []string{"a"}},
		},
	)
	require.NoError(t, cb.handleFailedStep(context.Background(), stepRun, wc))
	assert.Equal(t, "wr-1", capturedRunID)
	assert.Equal(t, "a", capturedStepRef)
}
