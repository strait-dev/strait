package workflow

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestTriggerStartsInPlanOrder_PIPE226(t *testing.T) {
	t.Parallel()

	steps := []domain.WorkflowStep{
		{ID: "s-c", StepRef: "c", JobID: "job-c"},
		{ID: "s-a", StepRef: "a", JobID: "job-a"},
		{ID: "s-b", StepRef: "b", JobID: "job-b"},
	}
	var started []string
	ms := &mockEngineStore{
		getWorkflowFn: func(context.Context, string) (*domain.Workflow, error) {
			return &domain.Workflow{ID: "wf", ProjectID: "proj-1", Enabled: true, Version: 1}, nil
		},
		listStepsByWorkflowVerFn: func(context.Context, string, int) ([]domain.WorkflowStep, error) {
			return steps, nil
		},
	}
	runs := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		started = append(started, run.JobID)
		return nil
	}}
	engine := NewWorkflowEngine(ms, runs, slog.Default())

	_, err := engine.TriggerWorkflow(context.Background(), "wf", "proj-1", nil, "", nil, nil)

	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "c"}, PlanOrder(steps))
	assert.Equal(t, []string{"job-a", "job-b", "job-c"}, started)
}
