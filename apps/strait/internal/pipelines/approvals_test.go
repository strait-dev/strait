package pipelines

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/store"
)

// askedApprovals notes what a transition asks of the approvals module.
type askedApprovals struct {
	approved bool
	steps    []approvals.StepRequest
	canceled []string
	err      error
}

func (a *askedApprovals) RequestStep(
	_ context.Context, _ *store.Queries, _ store.ProjectScope, ask approvals.StepRequest,
) (*approvals.Approval, *domain.AuditEvent, error) {
	a.steps = append(a.steps, ask)
	return nil, nil, a.err
}

func (a *askedApprovals) CancelRuns(_ context.Context, _ *store.Queries, _ store.ProjectScope, runIDs []string) ([]*domain.AuditEvent, error) {
	a.canceled = append(a.canceled, runIDs...)
	return nil, a.err
}

func (a *askedApprovals) StepApproved(context.Context, *store.Queries, store.ProjectScope, string, string) (bool, error) {
	return a.approved, nil
}

func (a *askedApprovals) CancelStep(
	_ context.Context, _ *store.Queries, _ store.ProjectScope, _, stepRunID, reason string,
) ([]*domain.AuditEvent, error) {
	a.canceled = append(a.canceled, stepRunID+" "+reason)
	return nil, a.err
}

func TestStepsAskForApprovals(t *testing.T) {
	t.Parallel()

	start := func(asked *askedApprovals, step *domain.PipelineStep) (*domain.PipelineStepRun, error) {
		engine := NewPipelineEngine(&mockEngineStore{
			getJobCostEstimateFn: func(context.Context, string) (*domain.JobCostEstimate, error) {
				return &domain.JobCostEstimate{AvgCostMicrousd: 200}, nil
			},
		}, &mockEngineQueue{}, slog.Default())
		engine.approvals = asked
		stepRun := &domain.PipelineStepRun{ID: "sr-1", Status: domain.StepPending}
		return stepRun, engine.startStep(context.Background(), stepRun, step,
			&domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", EnvironmentID: "env-1"}, nil)
	}
	gate := func(timeout int, action string) *domain.PipelineStep {
		return &domain.PipelineStep{
			ID: "s-1", StepRef: "gate", JobID: "job-1", CostGateThresholdMicrousd: 100,
			CostGateTimeoutSecs: timeout, CostGateDefaultAction: action,
		}
	}

	for name, tt := range map[string]struct {
		step    *domain.PipelineStep
		timeout time.Duration
		outcome approvals.TimeoutOutcome
		who     []string
	}{
		"PIPE-080 a cost gate waits for the default time":         {gate(0, ""), domain.DefaultEventTimeoutSecs * time.Second, "", nil},
		"PIPE-080 the time of a cost gate has a limit":            {gate(domain.MaxEventTimeoutSecs+10, ""), domain.MaxEventTimeoutSecs * time.Second, "", nil},
		"PIPE-121 a cost gate may be approved when nobody is":     {gate(60, "approve"), time.Minute, approvals.TimeoutApprove, nil},
		"PIPE-112 an approval step with no time waits for ever":   {&domain.PipelineStep{StepRef: "ok", StepType: domain.PipelineStepTypeApproval, ApprovalApprovers: []string{"ana"}}, 0, "", []string{"ana"}},
		"PIPE-112 an approval step asks its approvers for a time": {&domain.PipelineStep{StepRef: "ok", StepType: domain.PipelineStepTypeApproval, ApprovalApprovers: []string{"ana"}, ApprovalTimeoutSecs: 30}, 30 * time.Second, "", []string{"ana"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			asked := &askedApprovals{}
			stepRun, err := start(asked, tt.step)
			require.NoError(t, err)
			assert.Equal(t, domain.StepWaiting, stepRun.Status)
			require.Len(t, asked.steps, 1)
			got := asked.steps[0]
			assert.Equal(t, []string{"sr-1", "wr-1", "env-1"}, []string{got.StepRunID, got.RunID, got.EnvironmentID})
			assert.Equal(t, tt.timeout, got.Timeout)
			assert.Equal(t, tt.outcome == approvals.TimeoutApprove, got.TimeoutOutcome == approvals.TimeoutApprove)
			assert.Equal(t, tt.who, got.Approvers)
		})
	}

	t.Run("PIPE-121 a step whose cost was approved starts and asks nobody again", func(t *testing.T) {
		t.Parallel()
		asked := &askedApprovals{approved: true}
		stepRun, err := start(asked, gate(0, ""))
		require.NoError(t, err)
		assert.Equal(t, domain.StepRunning, stepRun.Status)
		assert.Empty(t, asked.steps)
	})

	t.Run("DUR-031 a step whose approval cannot be asked for does not start", func(t *testing.T) {
		t.Parallel()
		refused := errors.New("approval insert failed")
		stepRun, err := start(&askedApprovals{err: refused}, gate(0, ""))
		require.ErrorIs(t, err, refused)
		assert.Equal(t, domain.StepPending, stepRun.Status)
	})
}

func TestApprovedStep(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		approval approvals.Approval
		status   domain.StepRunStatus
		cause    string
	}{
		"PIPE-115 approved":  {approvals.Approval{State: approvals.StateApproved}, domain.StepCompleted, ""},
		"PIPE-116 rejected":  {approvals.Approval{State: approvals.StateRejected, ReasonCode: "too_risky"}, domain.StepFailed, "approval rejected: too_risky"},
		"PIPE-119 timed out": {approvals.Approval{State: approvals.StateExpired}, domain.StepFailed, "approval timed out"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			status, cause := approvedStep(&tt.approval)
			assert.Equal(t, tt.status, status)
			assert.Equal(t, tt.cause, cause)
		})
	}
}
