package scheduler

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stepRepairStore is a reaper store that can list steps that lost a write.
type stepRepairStore struct {
	*mockReaperStore

	missingProgression []store.StepRunMissingProgression
	waitingNoWait      []store.ApprovalStepMissingApproval
	reopenable         map[string]bool

	progressionEvents []string
	reopened          []string
	graces            []time.Duration
}

func (s *stepRepairStore) ListStepRunsMissingProgression(_ context.Context, grace time.Duration, _ int) ([]store.StepRunMissingProgression, error) {
	s.graces = append(s.graces, grace)
	return s.missingProgression, nil
}

func (s *stepRepairStore) CreateWorkflowProgressionEvent(_ context.Context, _, stepRunID, _, status string) error {
	s.progressionEvents = append(s.progressionEvents, stepRunID+":"+status)
	return nil
}

func (s *stepRepairStore) ListWaitingStepRunsWithoutWait(_ context.Context, grace time.Duration, _ int) ([]store.ApprovalStepMissingApproval, error) {
	s.graces = append(s.graces, grace)
	return s.waitingNoWait, nil
}

func (s *stepRepairStore) ReopenWaitingStepRun(_ context.Context, id string) (bool, error) {
	if s.reopenable[id] {
		s.reopened = append(s.reopened, id)
		return true, nil
	}
	return false, nil
}

func (s *stepRepairStore) ListOrphanedStepRuns(context.Context) ([]store.OrphanedStepRun, error) {
	return nil, nil
}

func (s *stepRepairStore) ResetStuckWebhookDeliveries(context.Context) (int64, error) { return 0, nil }

// reconcilingCallback records the runs the reaper asked to reconcile.
type reconcilingCallback struct {
	mockWorkflowCallback
	reconciled []string
}

func (c *reconcilingCallback) ReconcileWorkflowRun(_ context.Context, workflowRunID string) error {
	c.reconciled = append(c.reconciled, workflowRunID)
	return nil
}

func TestReaperStepRepair(t *testing.T) {
	t.Parallel()

	t.Run("DUR-005 a completed step with no progression event gets one", func(t *testing.T) {
		t.Parallel()
		st := &stepRepairStore{
			mockReaperStore: &mockReaperStore{},
			missingProgression: []store.StepRunMissingProgression{
				{StepRunID: "sr-1", StepRef: "a", WorkflowRunID: "wr-1"},
			},
		}
		r := NewReaper(st, time.Second, 30*time.Second, 0, 0, false, &mockWorkflowCallback{})

		r.reapOrphanedStepRuns(context.Background())

		assert.Equal(t, []string{"sr-1:completed"}, st.progressionEvents)
		assert.Equal(t, stepRepairGrace, st.graces[0], "a step that is being advanced right now is left alone")
	})

	t.Run("DUR-031 a step waiting with no wait row is reopened and its run reconciled", func(t *testing.T) {
		t.Parallel()
		st := &stepRepairStore{
			mockReaperStore: &mockReaperStore{},
			waitingNoWait: []store.ApprovalStepMissingApproval{
				{StepRunID: "sr-lost", WorkflowRunID: "wr-1"},
				{StepRunID: "sr-moved-on", WorkflowRunID: "wr-2"},
			},
			reopenable: map[string]bool{"sr-lost": true},
		}
		cb := &reconcilingCallback{}
		r := NewReaper(st, time.Second, 30*time.Second, 0, 0, false, cb)

		r.reapOrphanedStepRuns(context.Background())

		assert.Equal(t, []string{"sr-lost"}, st.reopened)
		assert.Equal(t, []string{"wr-1"}, cb.reconciled, "a step that moved on is not restarted")
	})

	t.Run("DUR-005 a stalled running run is reconciled in place", func(t *testing.T) {
		t.Parallel()
		started := time.Now().Add(-time.Hour)
		st := &stalledStore{
			mockReaperStore: &mockReaperStore{},
			runs:            []domain.WorkflowRun{{ID: "wr-stalled", WorkflowID: "wf-1", Status: domain.WfStatusRunning, StartedAt: &started}},
		}
		cb := &reconcilingCallback{
			mockWorkflowCallback: mockWorkflowCallback{
				resumeWorkflowFn: func(context.Context, string) error {
					require.Fail(t, "ResumeWorkflowRun resumes a paused run and refuses a running one")
					return nil
				},
			},
		}
		r := NewReaper(st, time.Second, 30*time.Second, 0, 0, false, cb).
			WithStalledThreshold(time.Minute).
			WithStalledAction("reconcile")

		r.reapStalledWorkflows(context.Background())

		assert.Equal(t, []string{"wr-stalled"}, cb.reconciled)
	})
}

type stalledStore struct {
	*mockReaperStore
	runs []domain.WorkflowRun
}

func (s *stalledStore) ListStalledWorkflowRuns(context.Context, time.Duration) ([]domain.WorkflowRun, error) {
	return s.runs, nil
}
