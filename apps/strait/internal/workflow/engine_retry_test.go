package workflow

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A retry is a new running run, so it is counted against max_concurrent_runs and
// refused before any step run exists.
func TestRetryWorkflowRun_TakesAPlaceUnderTheRunLimit(t *testing.T) {
	t.Parallel()

	var limit, steps int
	ms := &mockEngineStore{
		getWorkflowRunFn: func(context.Context, string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: "run-1", WorkflowID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusFailed, WorkflowVersion: 1}, nil
		},
		getWorkflowFn: func(context.Context, string) (*domain.Workflow, error) {
			return &domain.Workflow{ID: "wf-1", ProjectID: "proj-1", Enabled: true, Version: 1, MaxConcurrentRuns: 2}, nil
		},
		listStepsByWorkflowVerFn: func(context.Context, string, int) ([]domain.WorkflowStep, error) {
			return []domain.WorkflowStep{{ID: "step-a", JobID: "job-a", StepRef: "a"}}, nil
		},
		createWorkflowRunBootstrapFn: func(context.Context, *domain.WorkflowRun, []domain.WorkflowStepRun, time.Time) error {
			return domain.WorkflowRunLimitReached("wf-1", 2)
		},
		createWorkflowStepRunFn: func(context.Context, *domain.WorkflowStepRun) error {
			steps++
			return nil
		},
	}
	ms.onRunLimit = func(maxRunning int) { limit = maxRunning }
	engine := NewWorkflowEngine(ms, &mockEngineQueue{}, slog.Default())

	_, err := engine.RetryWorkflowRun(t.Context(), "run-1")

	require.ErrorIs(t, err, domain.ErrWorkflowRunLimit)
	assert.Equal(t, 2, limit)
	assert.Zero(t, steps)
}
