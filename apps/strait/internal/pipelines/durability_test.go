//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package pipelines

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// atomicApprovalStore puts an approval step in `waiting` and creates its
// approval row in one call, the way the Postgres store does.
type atomicApprovalStore struct {
	*mockEngineStore

	waited []string
	err    error
}

func (s *atomicApprovalStore) MarkApprovalStepWaiting(_ context.Context, stepRunID string, _ time.Time, _ *domain.PipelineStepApproval) error {
	s.waited = append(s.waited, stepRunID)
	return s.err
}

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

	t.Run("DUR-031 an approval step waits and gets its approval row in one write", func(t *testing.T) {
		t.Parallel()
		separateStatus := false
		separateApproval := false
		base := &mockEngineStore{
			updateStepRunStatusFn: func(context.Context, string, domain.StepRunStatus, map[string]any) error {
				separateStatus = true
				return nil
			},
			createPipelineStepApprovalFn: func(context.Context, *domain.PipelineStepApproval) error {
				separateApproval = true
				return nil
			},
		}
		st := &atomicApprovalStore{mockEngineStore: base}
		engine := NewPipelineEngine(st, &mockEngineQueue{}, slog.Default())
		stepRun := &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "gate", Status: domain.StepPending}
		step := &domain.PipelineStep{StepRef: "gate", StepType: domain.PipelineStepTypeApproval, ApprovalApprovers: []string{"a@example.com"}}
		wfRun := &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", Payload: json.RawMessage(`{}`)}

		require.NoError(t, engine.startStep(context.Background(), stepRun, step, wfRun, nil))

		assert.Equal(t, []string{"sr-1"}, st.waited)
		assert.False(t, separateStatus, "the waiting status is part of the single write")
		assert.False(t, separateApproval, "the approval row is part of the single write")
		assert.Equal(t, domain.StepWaiting, stepRun.Status)
	})

	t.Run("DUR-031 a failed approval write leaves the step unstarted and makes no trigger", func(t *testing.T) {
		t.Parallel()
		triggerCreated := false
		base := &mockEngineStore{
			createEventTriggerFn: func(context.Context, *domain.EventTrigger) error {
				triggerCreated = true
				return nil
			},
		}
		boom := errors.New("connection lost")
		st := &atomicApprovalStore{mockEngineStore: base, err: boom}
		engine := NewPipelineEngine(st, &mockEngineQueue{}, slog.Default())
		stepRun := &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "gate", Status: domain.StepPending}
		step := &domain.PipelineStep{StepRef: "gate", StepType: domain.PipelineStepTypeApproval}
		wfRun := &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", Payload: json.RawMessage(`{}`)}

		err := engine.startStep(context.Background(), stepRun, step, wfRun, nil)

		require.ErrorIs(t, err, boom)
		assert.Equal(t, domain.StepPending, stepRun.Status, "the in-memory step is not marked waiting")
		assert.False(t, triggerCreated)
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
