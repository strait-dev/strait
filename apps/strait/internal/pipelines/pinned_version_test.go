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

func TestPIPE054_StepsComeFromThePinnedVersionOnly(t *testing.T) {
	t.Parallel()

	callback := func(steps map[int][]domain.PipelineStep) *StepCallback {
		return NewStepCallback(&mockCallbackStore{
			listStepsByPipelineVerFn: func(_ context.Context, _ string, version int) ([]domain.PipelineStep, error) {
				return steps[version], nil
			},
		}, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
	}
	run := func(version int, overrides ...domain.StepOverride) *domain.PipelineRun {
		return &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", PipelineID: "wf-1", PipelineVersion: version, StepOverrides: overrides}
	}
	versions := map[int][]domain.PipelineStep{
		1: {{ID: "s1", StepRef: "build"}, {ID: "s2", StepRef: "deploy"}},
		2: {{ID: "s3", StepRef: "other"}},
	}

	t.Run("PIPE-054 a run reads the version it is pinned to, with its own overrides", func(t *testing.T) {
		t.Parallel()
		cb := callback(versions)
		steps, err := cb.loadStepDefinitions(t.Context(), run(1, domain.StepOverride{StepRef: "deploy"}))
		require.NoError(t, err)
		require.Len(t, steps, 1)
		assert.Equal(t, "s1", steps[0].ID)

		steps, err = cb.loadStepDefinitions(t.Context(), run(1))
		require.NoError(t, err)
		assert.Len(t, steps, 2, "the overrides of one run do not reach another run of the version")
	})

	t.Run("PIPE-054 a version that cannot be read is an error, not the steps of another version", func(t *testing.T) {
		t.Parallel()
		_, err := callback(versions).loadStepDefinitions(t.Context(), run(3))
		require.ErrorIs(t, err, store.ErrPipelineVersionNotFound)
	})
}
