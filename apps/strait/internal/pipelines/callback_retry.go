package pipelines

import (
	"context"
	"fmt"
	"time"

	"strait/internal/approvals"
	"strait/internal/domain"
)

// A job step's retry policy is spent inside its job run: the run carries the step's attempt budget
// and each attempt keeps the run's idempotency key. A run that reaches a final state has no attempt
// left for the step, so its failure is the step's failure.

// failPipelineAndCancel marks the pipeline as failed, cancels remaining steps, starts the undo its
// pipeline asks for, and propagates to parent. A step takes the deadline of its pipeline run, so a step
// that failed past that deadline ended because the pipeline run timed out, whichever timer came first.
func (s *StepCallback) failPipelineAndCancel(ctx context.Context, wfRun *domain.PipelineRun, stepRun *domain.PipelineStepRun) error {
	cause := stepRun.Error
	if cause == "" && stepRun.Status == domain.StepCanceled {
		cause = fmt.Sprintf("step %s was canceled", stepRun.StepRef)
	}
	// A paused run fails with the step: its open steps are canceled below, so it would have
	// nothing to resume.
	if wfRun.Status == domain.WfStatusRunning || wfRun.Status == domain.WfStatusPaused {
		now := time.Now()
		to := domain.WfStatusFailed
		fields := map[string]any{fieldError: cause, fieldFinishedAt: now, fieldFailureReason: string(domain.FailureReasonJobError)}
		if wfRun.ExpiresAt != nil && !now.Before(*wfRun.ExpiresAt) {
			to = domain.WfStatusTimedOut
			fields = map[string]any{fieldError: pipelineTimedOut, fieldFinishedAt: now}
		}
		if err := s.setPipelineRunStatus(ctx, wfRun.ProjectID, wfRun.ID, wfRun.Status, to, fields); err != nil {
			return fmt.Errorf("mark pipeline failed: %w", err)
		}
		s.after(ctx, func(ctx context.Context) { recordPipelineActiveRunDelta(ctx, -1) })
		wfRun.Status = to
		wfRun.FinishedAt = &now
		if err := s.beginUndoAtEnd(ctx, wfRun); err != nil {
			return err
		}
	}
	if err := s.cancelRemainingSteps(ctx, wfRun.ProjectID, stepRun.PipelineRunID); err != nil {
		return fmt.Errorf("cancel remaining steps: %w", err)
	}
	return s.propagateToParent(ctx, wfRun, nil)
}

func (s *StepCallback) cancelRemainingSteps(ctx context.Context, projectID, pipelineRunID string) error {
	scope, err := projectScopeOf(projectID)
	if err != nil {
		return err
	}
	jobRuns, err := lockStepTrees(ctx, s.store, scope, []string{pipelineRunID})
	if err != nil {
		return fmt.Errorf("lock runs of the pipeline run: %w", err)
	}
	now := time.Now()
	canceled, err := s.cancelNonTerminalStepRuns(ctx, projectID, pipelineRunID, now, "")
	if err != nil {
		return fmt.Errorf("cancel non-terminal step runs: %w", err)
	}
	// The job runs of the open steps end with their rows, as when the cancel route ends the run:
	// a queued one ends canceled and a running one gets the cancel its worker or endpoint receives.
	if _, err := s.store.CancelJobRunsByPipelineRunScoped(ctx, scope, pipelineRunID, now, ""); err != nil {
		return fmt.Errorf("cancel job runs of open steps: %w", err)
	}
	jobsBelow, err := cancelBelowSteps(ctx, s.store, scope, jobRuns, now)
	if err != nil {
		return err
	}
	canceledJobs, err := s.store.ListCanceledStepJobIDsScoped(ctx, scope, pipelineRunID)
	if err != nil {
		return fmt.Errorf("read the jobs of the canceled runs: %w", err)
	}
	s.ReleaseDependents(ctx, append(canceledJobs, jobsBelow...)...)
	if canceled.AskedPeople {
		return s.cancelRunApprovals(ctx, projectID, pipelineRunID)
	}
	return nil
}

func (s *StepCallback) skipDependentSteps(ctx context.Context, pipelineRunID string, wc *wfCtx, failedStepRef string) error {
	if wc.dependents == nil {
		wc.dependents = dependentsByRef(wc.steps)
	}
	refs := descendants(wc.dependents, failedStepRef)
	if len(refs) == 0 {
		return nil
	}
	now := time.Now()
	skipped, err := s.store.SkipStepRunsByRefs(ctx, pipelineRunID, refs, now)
	if err != nil {
		return fmt.Errorf("skip step runs by refs: %w", err)
	}
	for _, stepRunID := range skipped.AskedPeople {
		if err := s.cancelApprovalOfStep(ctx, wc.run, stepRunID, approvals.ReasonStepSkipped); err != nil {
			return err
		}
	}
	return nil
}
