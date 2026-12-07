package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// atomicCompletionStore completes a step and queues its progression event in
// one call, the way the Postgres store does.
type atomicCompletionStore struct {
	*mockCallbackStore
	completed []domain.StepRunStatus
	err       error
}

func (s *atomicCompletionStore) CompleteStepRunWithProgression(_ context.Context, _ string, _, to domain.StepRunStatus, _ map[string]any, _, _ string) error {
	s.completed = append(s.completed, to)
	return s.err
}

// atomicApprovalStore puts an approval step in `waiting` and creates its
// approval row in one call, the way the Postgres store does.
type atomicApprovalStore struct {
	*mockEngineStore
	waited []string
	err    error
}

func (s *atomicApprovalStore) MarkApprovalStepWaiting(_ context.Context, stepRunID string, _ time.Time, _ *domain.WorkflowStepApproval) error {
	s.waited = append(s.waited, stepRunID)
	return s.err
}

func TestStepDurability(t *testing.T) {
	t.Parallel()

	t.Run("DUR-005 a completed job run completes its step and queues progression in one write", func(t *testing.T) {
		t.Parallel()
		separateUpdate := false
		separateEvent := false
		base := &mockCallbackStore{
			getStepRunByJobRunIDFn: func(context.Context, string) (*domain.WorkflowStepRun, error) {
				return &domain.WorkflowStepRun{ID: "sr-1", WorkflowRunID: "wr-1", StepRef: "s1", Status: domain.StepRunning}, nil
			},
			updateStepRunStatusFn: func(context.Context, string, domain.StepRunStatus, map[string]any) error {
				separateUpdate = true
				return nil
			},
			getWorkflowRunFn: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
				return &domain.WorkflowRun{ID: id, WorkflowID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByWorkflowVerFn: func(context.Context, string, int) ([]domain.WorkflowStep, error) {
				return []domain.WorkflowStep{{ID: "s1", StepRef: "s1"}}, nil
			},
			createWorkflowProgressionEventFn: func(context.Context, string, string, string, string) error {
				separateEvent = true
				return nil
			},
		}
		st := &atomicCompletionStore{mockCallbackStore: base}
		cb := NewStepCallback(st, NewWorkflowEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())

		err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{
			ID: "run-1", WorkflowStepRunID: "sr-1", Status: domain.RunStateCompleted, Result: json.RawMessage(`{"ok":true}`),
		})

		require.NoError(t, err)
		assert.Equal(t, []domain.StepRunStatus{domain.StepCompleted}, st.completed)
		assert.False(t, separateUpdate, "the step update is part of the single write")
		assert.False(t, separateEvent, "the progression event is part of the single write")
	})

	t.Run("DUR-005 a failed atomic completion is returned so the step stays running for the repair", func(t *testing.T) {
		t.Parallel()
		base := &mockCallbackStore{
			getStepRunByJobRunIDFn: func(context.Context, string) (*domain.WorkflowStepRun, error) {
				return &domain.WorkflowStepRun{ID: "sr-1", WorkflowRunID: "wr-1", StepRef: "s1", Status: domain.StepRunning}, nil
			},
			getWorkflowRunFn: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
				return &domain.WorkflowRun{ID: id, WorkflowID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByWorkflowVerFn: func(context.Context, string, int) ([]domain.WorkflowStep, error) {
				return []domain.WorkflowStep{{ID: "s1", StepRef: "s1"}}, nil
			},
		}
		boom := errors.New("connection lost")
		st := &atomicCompletionStore{mockCallbackStore: base, err: boom}
		cb := NewStepCallback(st, NewWorkflowEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())

		err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-1", WorkflowStepRunID: "sr-1", Status: domain.RunStateCompleted})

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
			createWorkflowStepApprovalFn: func(context.Context, *domain.WorkflowStepApproval) error {
				separateApproval = true
				return nil
			},
		}
		st := &atomicApprovalStore{mockEngineStore: base}
		engine := NewWorkflowEngine(st, &mockEngineQueue{}, slog.Default())
		stepRun := &domain.WorkflowStepRun{ID: "sr-1", WorkflowRunID: "wr-1", StepRef: "gate", Status: domain.StepPending}
		step := &domain.WorkflowStep{StepRef: "gate", StepType: domain.WorkflowStepTypeApproval, ApprovalApprovers: []string{"a@example.com"}}
		wfRun := &domain.WorkflowRun{ID: "wr-1", ProjectID: "proj-1", Payload: json.RawMessage(`{}`)}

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
		engine := NewWorkflowEngine(st, &mockEngineQueue{}, slog.Default())
		stepRun := &domain.WorkflowStepRun{ID: "sr-1", WorkflowRunID: "wr-1", StepRef: "gate", Status: domain.StepPending}
		step := &domain.WorkflowStep{StepRef: "gate", StepType: domain.WorkflowStepTypeApproval}
		wfRun := &domain.WorkflowRun{ID: "wr-1", ProjectID: "proj-1", Payload: json.RawMessage(`{}`)}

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
			getWorkflowRunFn: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
				return &domain.WorkflowRun{ID: id, WorkflowID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByWorkflowVerFn: func(context.Context, string, int) ([]domain.WorkflowStep, error) {
				return []domain.WorkflowStep{{ID: "a", StepRef: "a"}, {ID: "b", StepRef: "b", DependsOn: []string{"a"}}}, nil
			},
			listStepRunStatusesByWorkflowRunFn: func(context.Context, string) (map[string]domain.StepRunStatus, error) {
				return map[string]domain.StepRunStatus{"a": domain.StepCompleted, "b": domain.StepPending, "c": domain.StepFailed}, nil
			},
			incrementStepDepsBatchFn: nil,
			incrementStepDepsFn: func(_ context.Context, _ string, ref string) ([]store.StepDepResult, error) {
				incremented = append(incremented, ref)
				return nil, nil
			},
			countNonTerminalStepRunsFn: func(context.Context, string) (int, error) { return 1, nil },
			updateWorkflowRunStatusFn: func(_ context.Context, _ string, _, to domain.WorkflowRunStatus, _ map[string]any) error {
				completedRun = to == domain.WfStatusCompleted
				return nil
			},
		}
		cb := NewStepCallback(ms, NewWorkflowEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())

		require.NoError(t, cb.ReconcileWorkflowRun(context.Background(), "wr-1"))

		assert.Equal(t, []string{"a"}, incremented, "only completed or skipped steps count toward their dependents")
		assert.False(t, completedRun, "a run with a step still open is not closed")
	})

	t.Run("DUR-005 reconcile leaves a paused or final run alone", func(t *testing.T) {
		t.Parallel()
		for _, status := range []domain.WorkflowRunStatus{domain.WfStatusPaused, domain.WfStatusCompleted, domain.WfStatusFailed} {
			ms := &mockCallbackStore{
				getWorkflowRunFn: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
					return &domain.WorkflowRun{ID: id, WorkflowID: "wf-1", Status: status}, nil
				},
				listStepsByWorkflowVerFn: func(context.Context, string, int) ([]domain.WorkflowStep, error) {
					return []domain.WorkflowStep{{ID: "a", StepRef: "a"}}, nil
				},
				listStepRunStatusesByWorkflowRunFn: func(context.Context, string) (map[string]domain.StepRunStatus, error) {
					require.Fail(t, "a paused or final run is not advanced")
					return nil, nil
				},
			}
			cb := NewStepCallback(ms, NewWorkflowEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())

			require.NoError(t, cb.ReconcileWorkflowRun(context.Background(), "wr-1"), string(status))
		}
	})
}
