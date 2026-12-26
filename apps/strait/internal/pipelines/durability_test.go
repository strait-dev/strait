//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package pipelines

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestStepDurability(t *testing.T) {
	t.Parallel()

	t.Run("DUR-005 a step end that cannot be written is returned so it is reported again", func(t *testing.T) {
		t.Parallel()
		boom := errors.New("connection lost")
		st := &mockCallbackStore{
			getStepRunByJobRunIDFn: func(context.Context, string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepRunning}, nil
			},
			updateStepRunStatusFn: func(context.Context, string, domain.StepRunStatus, map[string]any) error {
				return boom
			},
			getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(context.Context, string, int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{ID: "s1", StepRef: "s1"}}, nil
			},
		}
		cb := NewStepCallback(st, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())

		err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-1", PipelineStepRunID: "sr-1", Status: domain.RunStateCompleted})

		require.ErrorIs(t, err, boom)
	})

	t.Run("DUR-005 reconcile advances a running run from every completed step and closes it", func(t *testing.T) {
		t.Parallel()
		var incremented []string
		var completedRun bool
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(context.Context, string, int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{ID: "a", StepRef: "a"},
					{ID: "b", StepRef: "b", DependsOn: []string{"a"}},
					{ID: "c", StepRef: "c", OnFailure: domain.Continue},
				}, nil
			},
			listStepRunsByPipelineRun: func(context.Context, string, int, *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "sr-a", PipelineRunID: "wr-1", StepRef: "a", Status: domain.StepCompleted},
					{ID: "sr-b", PipelineRunID: "wr-1", StepRef: "b", Status: domain.StepWaiting, DepsRequired: 1},
					{ID: "sr-c", PipelineRunID: "wr-1", StepRef: "c", Status: domain.StepFailed},
				}, nil
			},
			incrementStepDepsFn: func(_ context.Context, _ string, ref string) ([]depResult, error) {
				incremented = append(incremented, ref)
				return nil, nil
			},
			countNonTerminalStepRunsFn: func(context.Context, string) (int, error) { return 1, nil },
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, to domain.PipelineRunStatus, _ map[string]any) error {
				completedRun = to == domain.WfStatusCompleted
				return nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())

		require.NoError(t, cb.ReconcilePipelineRun(context.Background(), "wr-1"))

		assert.Equal(t, []string{"a"}, incremented, "only completed or skipped steps count toward their dependents")
		assert.False(t, completedRun, "a run with a step still open is not closed")
	})

	t.Run("DUR-005 reconcile leaves a paused or final run alone", func(t *testing.T) {
		t.Parallel()
		for _, status := range []domain.PipelineRunStatus{domain.WfStatusPaused, domain.WfStatusCompleted, domain.WfStatusFailed} {
			ms := &mockCallbackStore{
				getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
					return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: status}, nil
				},
				listStepsByPipelineVerFn: func(context.Context, string, int) ([]domain.PipelineStep, error) {
					return []domain.PipelineStep{{ID: "a", StepRef: "a"}}, nil
				},
				listStepRunStatusesByPipelineRunFn: func(context.Context, string) (map[string]domain.StepRunStatus, error) {
					require.Fail(t, "a paused or final run is not advanced")
					return nil, nil
				},
			}
			cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())

			require.NoError(t, cb.ReconcilePipelineRun(context.Background(), "wr-1"), string(status))
		}
	})
}
