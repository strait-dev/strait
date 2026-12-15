package pipelines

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

	steps := []domain.PipelineStep{
		{ID: "s-c", StepRef: "c", JobID: "job-c"},
		{ID: "s-a", StepRef: "a", JobID: "job-a"},
		{ID: "s-b", StepRef: "b", JobID: "job-b"},
	}
	var started []string
	ms := &mockEngineStore{
		getPipelineFn: func(context.Context, string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: "wf", ProjectID: "proj-1", Enabled: true, Version: 1}, nil
		},
		listStepsByPipelineVerFn: func(context.Context, string, int) ([]domain.PipelineStep, error) {
			return steps, nil
		},
	}
	runs := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		started = append(started, run.JobID)
		return nil
	}}
	engine := NewPipelineEngine(ms, runs, slog.Default())

	_, err := engine.TriggerPipeline(context.Background(), "wf", "proj-1", nil, "", nil, nil)

	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "c"}, PlanOrder(steps))
	assert.Equal(t, []string{"job-a", "job-b", "job-c"}, started)
}
