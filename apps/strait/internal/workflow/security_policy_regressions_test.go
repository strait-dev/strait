package workflow

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestSkipStepRejectsPendingApprovalFromNonApprover(t *testing.T) {
	t.Parallel()
	updateCalled := false
	ms := &mockCallbackStore{
		getWorkflowRunFn: func(_ context.Context, _ string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: "wr-1", WorkflowID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByWorkflowVerFn: func(_ context.Context, _ string, _ int) ([]domain.WorkflowStep, error) {
			return []domain.WorkflowStep{{StepRef: "s1"}}, nil
		},
		getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.WorkflowStepRun, error) {
			return &domain.WorkflowStepRun{ID: "sr-1", WorkflowRunID: "wr-1", StepRef: "s1", Status: domain.StepPending}, nil
		},
		getWorkflowStepApprovalFn: func(_ context.Context, _ string) (*domain.WorkflowStepApproval, error) {
			return &domain.WorkflowStepApproval{ID: "apr-1", Status: domain.ApprovalStatusPending, Approvers: []string{"alice"}}, nil
		},
		updateWorkflowStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
			updateCalled = true
			return nil
		},
	}
	cb := NewStepCallback(ms, NewWorkflowEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())

	err := cb.SkipStep(context.Background(), "wr-1", "s1", "reason", "bob")

	require.ErrorContains(t, err, "not an allowed approver")
	assert.False(t, updateCalled)
}

func TestForceCompleteStepRefusesApprovalStep(t *testing.T) {
	t.Parallel()
	updateCalled := false
	ms := &mockCallbackStore{
		getWorkflowRunFn: func(_ context.Context, _ string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: "wr-1", WorkflowID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByWorkflowVerFn: func(_ context.Context, _ string, _ int) ([]domain.WorkflowStep, error) {
			return []domain.WorkflowStep{{StepRef: "s1", StepType: domain.WorkflowStepTypeApproval}}, nil
		},
		getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.WorkflowStepRun, error) {
			return &domain.WorkflowStepRun{ID: "sr-1", WorkflowRunID: "wr-1", StepRef: "s1", Status: domain.StepPending}, nil
		},
		getWorkflowStepApprovalFn: func(_ context.Context, _ string) (*domain.WorkflowStepApproval, error) {
			return &domain.WorkflowStepApproval{ID: "apr-1", Status: domain.ApprovalStatusPending, Approvers: []string{"alice"}}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			updateCalled = true
			return nil
		},
	}
	cb := NewStepCallback(ms, NewWorkflowEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())

	err := cb.ForceCompleteStep(context.Background(), "wr-1", "s1", nil)

	require.ErrorContains(t, err, "cannot force-complete approval step")
	assert.False(t, updateCalled)
}

func TestTriggerWorkflowAppliesPolicyToRoutedCanarySteps(t *testing.T) {
	t.Parallel()
	ms := &mockEngineStore{
		getWorkflowFn: func(_ context.Context, id string) (*domain.Workflow, error) {
			return &domain.Workflow{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1, VersionID: "wf-v1"}, nil
		},
		getLatestWorkflowCanaryFn: func(_ context.Context, workflowID string) (*domain.CanaryDeployment, error) {
			return &domain.CanaryDeployment{WorkflowID: workflowID, ProjectID: "proj-1", SourceVersion: 1, TargetVersion: 2, TrafficPct: 100, Status: "active"}, nil
		},
		getWorkflowVersionFn: func(_ context.Context, _ string, version int) (*domain.WorkflowVersion, error) {
			return &domain.WorkflowVersion{WorkflowID: "wf-1", ProjectID: "proj-1", Version: version, VersionID: "wf-v2", Name: "Workflow v2", Slug: "workflow", Enabled: true}, nil
		},
		listStepsByWorkflowVerFn: func(_ context.Context, _ string, version int) ([]domain.WorkflowStep, error) {
			if version == 1 {
				return []domain.WorkflowStep{{ID: "step-v1", JobID: "job-v1", StepRef: "root", StepType: domain.WorkflowStepTypeJob}}, nil
			}
			return []domain.WorkflowStep{{ID: "step-v2", StepRef: "approve", StepType: domain.WorkflowStepTypeApproval}}, nil
		},
		getWorkflowPolicyFn: func(_ context.Context, _ store.ProjectScope) (*domain.WorkflowPolicy, error) {
			return &domain.WorkflowPolicy{ProjectID: "proj-1", ForbiddenStepTypes: []string{string(domain.WorkflowStepTypeApproval)}}, nil
		},
	}
	engine := NewWorkflowEngine(ms, &mockEngineQueue{}, slog.Default())

	_, err := engine.TriggerWorkflow(context.Background(), "wf-1", "proj-1", nil, "manual", nil, nil)

	require.ErrorIs(t, err, domain.ErrWorkflowPolicyViolation)
	assert.Contains(t, err.Error(), "forbidden step_type")
}

func TestRetryWorkflowRunAppliesProjectPolicy(t *testing.T) {
	t.Parallel()
	ms := &mockEngineStore{
		getWorkflowRunFn: func(_ context.Context, _ string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: "run-1", WorkflowID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusFailed, WorkflowVersion: 1}, nil
		},
		getWorkflowFn: func(_ context.Context, _ string) (*domain.Workflow, error) {
			return &domain.Workflow{ID: "wf-1", ProjectID: "proj-1", Enabled: true, Version: 1}, nil
		},
		listStepsByWorkflowVerFn: func(_ context.Context, _ string, _ int) ([]domain.WorkflowStep, error) {
			return []domain.WorkflowStep{{ID: "step-a", StepRef: "approve", StepType: domain.WorkflowStepTypeApproval}}, nil
		},
		getWorkflowPolicyFn: func(_ context.Context, _ store.ProjectScope) (*domain.WorkflowPolicy, error) {
			return &domain.WorkflowPolicy{ProjectID: "proj-1", ForbiddenStepTypes: []string{string(domain.WorkflowStepTypeApproval)}}, nil
		},
	}
	engine := NewWorkflowEngine(ms, &mockEngineQueue{}, slog.Default())

	_, err := engine.RetryWorkflowRun(context.Background(), "run-1")

	require.ErrorIs(t, err, domain.ErrWorkflowPolicyViolation)
}
