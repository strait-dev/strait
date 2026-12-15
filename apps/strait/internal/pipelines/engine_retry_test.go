package pipelines

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A retry is a new running run, so it is counted against max_concurrent_runs and
// refused before any step run exists.
func TestRetryPipelineRun_TakesAPlaceUnderTheRunLimit(t *testing.T) {
	t.Parallel()

	var limit, steps int
	ms := &mockEngineStore{
		getPipelineRunFn: func(context.Context, string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "run-1", PipelineID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusFailed, PipelineVersion: 1}, nil
		},
		getPipelineFn: func(context.Context, string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: "wf-1", ProjectID: "proj-1", Enabled: true, Version: 1, MaxConcurrentRuns: 2}, nil
		},
		listStepsByPipelineVerFn: func(context.Context, string, int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{ID: "step-a", JobID: "job-a", StepRef: "a"}}, nil
		},
		createPipelineRunBootstrapFn: func(context.Context, *domain.PipelineRun, []domain.PipelineStepRun, time.Time) error {
			return domain.PipelineRunLimitReached("wf-1", 2)
		},
		createPipelineStepRunFn: func(context.Context, *domain.PipelineStepRun) error {
			steps++
			return nil
		},
	}
	ms.onRunLimit = func(maxRunning int) { limit = maxRunning }
	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())

	_, err := engine.RetryPipelineRun(t.Context(), "run-1")

	require.ErrorIs(t, err, domain.ErrPipelineRunLimit)
	assert.Equal(t, 2, limit)
	assert.Zero(t, steps)
}
