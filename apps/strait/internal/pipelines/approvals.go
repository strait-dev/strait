package pipelines

import (
	"context"
	"fmt"
	"time"

	"github.com/samber/lo"

	"strait/internal/approvals"
	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// An approval step and a cost gate ask the approvals module directly. Their approval
// names the step run, and the run goes on in the transaction that ends the approval.

// stepApprovals is what a transition asks of the approvals module. Each call writes
// in the transaction of q and returns the Record entries the transition appends last.
type stepApprovals interface {
	RequestStep(ctx context.Context, q *storepkg.Queries, scope storepkg.ProjectScope, ask approvals.StepRequest) (*approvals.Approval, *domain.AuditEvent, error)
	CancelRuns(ctx context.Context, q *storepkg.Queries, scope storepkg.ProjectScope, runIDs []string) ([]*domain.AuditEvent, error)
	CancelStep(ctx context.Context, q *storepkg.Queries, scope storepkg.ProjectScope, runID, stepRunID, reason string) ([]*domain.AuditEvent, error)
}

// builtInApprovals asks for approvals on the channels every server has.
func builtInApprovals() stepApprovals {
	// It only refuses an empty list of channels.
	return lo.Must(approvals.NewRequester(approvals.BuiltInChannels()...))
}

// requestApproval makes a step wait for a person.
func (e *PipelineEngine) requestApproval(
	ctx context.Context,
	stepRun *domain.PipelineStepRun,
	step *domain.PipelineStep,
	wfRun *domain.PipelineRun,
	now time.Time,
	ask approvals.StepRequest,
) error {
	scope, err := projectScopeOf(wfRun.ProjectID)
	if err != nil {
		return err
	}
	ask.StepRunID, ask.RunID, ask.EnvironmentID = stepRun.ID, wfRun.ID, wfRun.EnvironmentID
	return e.waitFor(ctx, stepRun, step, wfRun, now, nil, func(ctx context.Context) error {
		if err := e.setStepRunStatus(ctx, wfRun.ProjectID, stepRun.ID, domain.StepWaiting, map[string]any{fieldStartedAt: now}); err != nil {
			return fmt.Errorf("set approval step waiting: %w", err)
		}
		_, asked, err := e.approvals.RequestStep(ctx, e.queries, scope, ask)
		if err != nil || asked == nil {
			return err
		}
		return e.record(ctx, e.store, asked)
	})
}

// cancelRunApprovals cancels the approvals of a run that ends in this transition.
func (s *StepCallback) cancelRunApprovals(ctx context.Context, projectID, runID string) error {
	scope, err := projectScopeOf(projectID)
	if err != nil {
		return err
	}
	entries, err := s.engine.approvals.CancelRuns(ctx, s.queries, scope, []string{runID})
	if err != nil {
		return fmt.Errorf("cancel approvals of the pipeline run: %w", err)
	}
	return s.record(ctx, s.store, entries...)
}

// cancelStepApproval cancels the approval of a step an operator moves on by hand.
func (s *StepCallback) cancelStepApproval(ctx context.Context, wfRun *domain.PipelineRun, stepRun *domain.PipelineStepRun, reason string) error {
	// A step that waits for nobody yet has asked for nothing.
	if stepRun.Status != domain.StepWaiting || stepRun.StartedAt == nil || s.engine == nil {
		return nil
	}
	scope, err := projectScopeOf(wfRun.ProjectID)
	if err != nil {
		return err
	}
	entries, err := s.engine.approvals.CancelStep(ctx, s.queries, scope, wfRun.ID, stepRun.ID, reason)
	if err != nil {
		return fmt.Errorf("cancel approval of step %s: %w", stepRun.StepRef, err)
	}
	return s.record(ctx, s.store, entries...)
}

// resolveApprovals ends the steps whose approvals ended and advances their runs. The
// caller holds the locks of the runs. A step that is over stays as it is.
func (s *StepCallback) resolveApprovals(ctx context.Context, outcomes []approvals.Outcome) error {
	byStep := make(map[string]*approvals.Approval, len(outcomes))
	ids := make([]string, 0, len(outcomes))
	for i := range outcomes {
		approval := &outcomes[i].Approval
		if approval.StepRunID != "" {
			byStep[approval.StepRunID] = approval
			ids = append(ids, approval.StepRunID)
		}
	}
	steps, contexts, err := s.lockWrittenSteps(ctx, ids)
	if err != nil {
		return err
	}
	now := time.Now()
	finished := make([]finishedStep, 0, len(steps))
	for i := range steps {
		step := steps[i]
		wc := contexts[step.PipelineRunID]
		if wc == nil || step.Status != domain.StepWaiting {
			continue
		}
		startedAt := step.StartedAt
		step.Status, step.Error = approvedStep(byStep[step.ID])
		step.FinishedAt = &now
		finished = append(finished, finishedStep{
			wc: wc, step: step, from: domain.StepWaiting,
			counted: func(ctx context.Context) { recordPipelineDurableWait(ctx, startedAt, now) },
		})
	}
	return s.finishSteps(ctx, finished)
}

// approvedStep is how a step ends with its approval.
func approvedStep(approval *approvals.Approval) (status domain.StepRunStatus, cause string) {
	switch approval.State {
	case approvals.StateApproved:
		return domain.StepCompleted, ""
	case approvals.StateExpired:
		return domain.StepFailed, "approval timed out"
	default:
		return domain.StepFailed, "approval rejected: " + approval.ReasonCode
	}
}

// ApprovalRuns is the adapter through which the approvals module works on pipeline
// runs: its transactions are transitions, so a decision commits with the progress of
// the step it ends.
func (s *StepCallback) ApprovalRuns() approvals.Runs { return approvalRuns{callback: s} }

type approvalRuns struct{ callback *StepCallback }

// InTx implements approvals.Runs.
func (r approvalRuns) InTx(ctx context.Context, fn func(context.Context, approvals.Tx) error) error {
	s := r.callback
	return transact(ctx, s.store, s.runQueue(), func(ctx context.Context, q *storepkg.Queries, in transition) error {
		bound, err := s.bind(ctx, q, in)
		if err != nil {
			return err
		}
		return fn(ctx, approvalTx{callback: bound})
	})
}

type approvalTx struct{ callback *StepCallback }

// Queries implements approvals.Tx.
func (t approvalTx) Queries() *storepkg.Queries { return t.callback.queries }

// LockRuns implements approvals.Tx. It takes the lock every transition of a run takes
// first.
func (t approvalTx) LockRuns(ctx context.Context, runs []approvals.Run) ([]approvals.Run, error) {
	return t.callback.queries.LockRunsOfApprovals(ctx, runs)
}

// Wake implements approvals.Tx. It leaves no row lock to take: the approvals module
// appends to the Record next, which nothing that waits for a row may hold.
func (t approvalTx) Wake(ctx context.Context, outcomes []approvals.Outcome) error {
	if err := t.callback.resolveApprovals(ctx, outcomes); err != nil {
		return err
	}
	return t.callback.effects.runLast(ctx)
}
