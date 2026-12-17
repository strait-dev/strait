package pipelines

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestTriggerReads(t *testing.T) {
	t.Parallel()

	newStore := func(reads, canaries *atomic.Int32) *mockEngineStore {
		return &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				reads.Add(1)
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true}, nil
			},
			getLatestPipelineCanaryFn: func(_ context.Context, _ string) (*domain.CanaryDeployment, error) {
				canaries.Add(1)
				return nil, domain.ErrCanaryNotFound
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{ID: "s1", JobID: "job-1", StepRef: "a"}}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "wr-1"
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef
				return nil
			},
		}
	}
	queue := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		run.ID = "jr-" + run.JobID
		return nil
	}}

	t.Run("PIPE-261 a trigger of a pipeline the caller read does not read it again", func(t *testing.T) {
		t.Parallel()
		var reads, canaries atomic.Int32
		engine := NewPipelineEngine(newStore(&reads, &canaries), queue, slog.New(slog.DiscardHandler))
		loaded := &domain.Pipeline{ID: "wf-1", ProjectID: "proj-1", Enabled: true, Version: 3}

		run, err := engine.TriggerLoadedPipeline(context.Background(), loaded, "proj-1", nil, domain.TriggerManual, nil, nil)
		require.NoError(t, err)
		assert.Equal(t, "wr-1", run.ID)
		assert.Zero(t, reads.Load(), "the pipeline was read again")
		assert.EqualValues(t, 1, canaries.Load(), "a pipeline that may have a canary is asked about it")
		assert.Equal(t, 3, loaded.Version, "the caller's pipeline is not changed")
	})

	t.Run("PIPE-261 a pipeline read that found no canary skips the canary read", func(t *testing.T) {
		t.Parallel()
		var reads, canaries atomic.Int32
		engine := NewPipelineEngine(newStore(&reads, &canaries), queue, slog.New(slog.DiscardHandler))
		loaded := &domain.Pipeline{ID: "wf-1", ProjectID: "proj-1", Enabled: true, NoCanary: true}

		_, err := engine.TriggerLoadedPipeline(context.Background(), loaded, "proj-1", nil, domain.TriggerManual, nil, nil)
		require.NoError(t, err)
		assert.Zero(t, canaries.Load())
	})

	t.Run("PIPE-261 a project that is not the pipeline's is a pipeline that is not found", func(t *testing.T) {
		t.Parallel()
		var reads, canaries atomic.Int32
		engine := NewPipelineEngine(newStore(&reads, &canaries), queue, slog.New(slog.DiscardHandler))
		loaded := &domain.Pipeline{ID: "wf-1", ProjectID: "proj-1", Enabled: true}

		_, err := engine.TriggerLoadedPipeline(context.Background(), loaded, "proj-2", nil, domain.TriggerManual, nil, nil)
		require.Error(t, err)
		assert.ErrorIs(t, err, store.ErrPipelineNotFound)
	})

	t.Run("PIPE-261 a disabled pipeline is refused as it is when the engine reads it", func(t *testing.T) {
		t.Parallel()
		var reads, canaries atomic.Int32
		engine := NewPipelineEngine(newStore(&reads, &canaries), queue, slog.New(slog.DiscardHandler))
		loaded := &domain.Pipeline{ID: "wf-1", ProjectID: "proj-1", Enabled: false}

		_, err := engine.TriggerLoadedPipeline(context.Background(), loaded, "", nil, domain.TriggerManual, nil, nil)
		assert.ErrorIs(t, err, domain.ErrPipelineDisabled)
	})
}
