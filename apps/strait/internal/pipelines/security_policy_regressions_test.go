package pipelines

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestForceCompleteStepRefusesApprovalStep(t *testing.T) {
	t.Parallel()
	updated := false
	ms := &mockCallbackStore{
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{StepRef: "s1", StepType: domain.PipelineStepTypeApproval}}, nil
		},
		getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepWaiting}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			updated = true
			return nil
		},
	}
	cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())

	err := cb.ForceCompleteStep(context.Background(), "wr-1", "s1", nil)

	require.ErrorContains(t, err, "cannot force-complete approval step")
	assert.False(t, updated)
}

func TestTriggerPipelineAppliesPolicyToRoutedCanarySteps(t *testing.T) {
	t.Parallel()
	ms := &mockEngineStore{
		getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1, VersionID: "p-v1"}, nil
		},
		getLatestPipelineCanaryFn: func(_ context.Context, pipelineID string) (*domain.CanaryDeployment, error) {
			return &domain.CanaryDeployment{PipelineID: pipelineID, ProjectID: "proj-1", SourceVersion: 1, TargetVersion: 2, TrafficPct: 100, Status: "active"}, nil
		},
		getPipelineVersionFn: func(_ context.Context, _ string, version int) (*domain.PipelineVersion, error) {
			return &domain.PipelineVersion{PipelineID: "p-1", ProjectID: "proj-1", Version: version, VersionID: "p-v2", Name: "Pipeline v2", Slug: "pipeline", Enabled: true}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, version int) ([]domain.PipelineStep, error) {
			if version == 1 {
				return []domain.PipelineStep{{ID: "step-v1", JobID: "job-v1", StepRef: "root", StepType: domain.PipelineStepTypeJob}}, nil
			}
			return []domain.PipelineStep{{ID: "step-v2", StepRef: "approve", StepType: domain.PipelineStepTypeApproval}}, nil
		},
		getPipelinePolicyFn: func(_ context.Context, _ store.ProjectScope) (*domain.PipelinePolicy, error) {
			return &domain.PipelinePolicy{ProjectID: "proj-1", ForbiddenStepTypes: []string{string(domain.PipelineStepTypeApproval)}}, nil
		},
	}
	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())

	_, err := engine.TriggerPipeline(context.Background(), "p-1", "proj-1", nil, "manual", nil, nil)

	require.ErrorIs(t, err, domain.ErrPipelinePolicyViolation)
	assert.Contains(t, err.Error(), "forbidden step_type")
}

func TestRetryPipelineRunAppliesProjectPolicy(t *testing.T) {
	t.Parallel()
	ms := &mockEngineStore{
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "run-1", PipelineID: "p-1", ProjectID: "proj-1", Status: domain.WfStatusFailed, PipelineVersion: 1}, nil
		},
		getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: "p-1", ProjectID: "proj-1", Enabled: true, Version: 1}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{ID: "step-a", StepRef: "approve", StepType: domain.PipelineStepTypeApproval}}, nil
		},
		getPipelinePolicyFn: func(_ context.Context, _ store.ProjectScope) (*domain.PipelinePolicy, error) {
			return &domain.PipelinePolicy{ProjectID: "proj-1", ForbiddenStepTypes: []string{string(domain.PipelineStepTypeApproval)}}, nil
		},
	}
	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())

	_, err := engine.RetryPipelineRun(context.Background(), "run-1")

	require.ErrorIs(t, err, domain.ErrPipelinePolicyViolation)
}
