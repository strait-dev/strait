package pipelines

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/samber/lo"

	"strait/internal/approvals"
	"strait/internal/crashpoint"
	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// An approval step and a cost gate ask the approvals module directly. Their approval
// names the step run, and the run goes on in the transaction that ends the approval.

// stepApprovals is what a transition asks of the approvals module. Each call writes
// in the transaction of q and returns the Record entries the transition appends last.
type stepApprovals interface {
	RequestStep(ctx context.Context, q *storepkg.Queries, scope storepkg.ProjectScope, ask approvals.StepRequest) (*approvals.Approval, *domain.AuditEvent, error)
	StepApproved(ctx context.Context, q *storepkg.Queries, scope storepkg.ProjectScope, runID, stepRunID string) (bool, error)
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

// stopStepWait closes what a step an operator moves on by hand waits for: an event, a sleep or an approval.
// The caller holds the run.
func (s *StepCallback) stopStepWait(ctx context.Context, wfRun *domain.PipelineRun, stepRun *domain.PipelineStepRun, reason string) error {
	// A step that waits for nobody yet has asked for nothing.
	if stepRun.Status != domain.StepWaiting || stepRun.StartedAt == nil || s.engine == nil {
		return nil
	}
	scope, err := projectScopeOf(wfRun.ProjectID)
	if err != nil {
		return err
	}
	if err := s.store.CancelStepWaitsScoped(ctx, scope, wfRun.ID, stepRun.ID, strings.ReplaceAll(reason, "_", " ")); err != nil {
		return fmt.Errorf("stop the wait of step %s: %w", stepRun.StepRef, err)
	}
	return s.cancelApprovalOfStep(ctx, wfRun, stepRun.ID, reason)
}

// cancelApprovalOfStep cancels the approval a step run waits for, if it waits for one.
func (s *StepCallback) cancelApprovalOfStep(ctx context.Context, wfRun *domain.PipelineRun, stepRunID, reason string) error {
	scope, err := projectScopeOf(wfRun.ProjectID)
	if err != nil {
		return err
	}
	entries, err := s.engine.approvals.CancelStep(ctx, s.queries, scope, wfRun.ID, stepRunID, reason)
	if err != nil {
		return fmt.Errorf("cancel approval of step run %s: %w", stepRunID, err)
	}
	return s.record(ctx, s.store, entries...)
}

// resolveApprovals ends the steps whose approvals ended and advances their runs. A job step behind a
// cost gate that is approved does not end: it starts its job, here or as soon as the run and its
// limits allow. The caller holds the locks of the runs. A step that is over stays as it is.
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
	released := make(map[*wfCtx][]string)
	for i := range steps {
		step := steps[i]
		wc, approval := contexts[step.PipelineRunID], byStep[step.ID]
		if wc == nil || approval == nil || step.Status != domain.StepWaiting {
			continue
		}
		startedAt := step.StartedAt
		if approval.State == approvals.StateApproved && wc.stepByRef[step.StepRef].StepType != domain.PipelineStepTypeApproval {
			released[wc] = append(released[wc], step.ID)
			s.after(ctx, func(ctx context.Context) { recordPipelineDurableWait(ctx, startedAt, now) })
			continue
		}
		step.Status, step.Error = approvedStep(approval)
		step.FinishedAt = &now
		finished = append(finished, finishedStep{
			wc: wc, step: step, from: domain.StepWaiting,
			counted: func(ctx context.Context) { recordPipelineDurableWait(ctx, startedAt, now) },
		})
	}
	gated, err := s.releaseGates(ctx, released)
	if err != nil {
		return err
	}
	if err := s.finishSteps(ctx, finished); err != nil {
		return err
	}
	return s.startGated(ctx, gated)
}

// startGated starts the released steps of the runs that may go on.
func (s *StepCallback) startGated(ctx context.Context, gated []*wfCtx) error {
	for _, wc := range gated {
		if pipelineProgressionShouldStop(wc.run) {
			continue
		}
		if err := s.startAllReady(ctx, wc); err != nil {
			return fmt.Errorf("start steps behind an approved cost gate: %w", err)
		}
	}
	return nil
}

// releaseGates makes steps whose cost was approved wait for their start and no longer for a person.
// A step that cannot start now, because its run is paused or at a limit, is started like any other
// that was held back. It returns the runs of the steps in a fixed order, which keeps two batches
// from taking the same rows crosswise.
func (s *StepCallback) releaseGates(ctx context.Context, released map[*wfCtx][]string) ([]*wfCtx, error) {
	gated := lo.Keys(released)
	slices.SortFunc(gated, func(a, b *wfCtx) int { return strings.Compare(a.run.ID, b.run.ID) })
	for _, wc := range gated {
		scope, err := wc.scope()
		if err != nil {
			return nil, err
		}
		if err := s.queries.ReleaseApprovedStepRuns(ctx, scope, wc.run.ID, released[wc]); err != nil {
			return nil, err
		}
	}
	if len(gated) > 0 {
		crashpoint.Hit(crashpoint.PipelineAfterGateApproved)
	}
	return gated, nil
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
	return transact(ctx, s.store, s.runQueue(), s.valueSession(), func(ctx context.Context, q *storepkg.Queries, in transition) error {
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
