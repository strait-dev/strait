package workflow

import (
	"context"
	"fmt"
	"time"

	"strait/internal/domain"
)

// A job step's retry policy is spent inside its job run: the run carries the step's attempt budget
// and each attempt keeps the run's idempotency key. A run that reaches a final state has no attempt
// left for the step, so its failure is the step's failure.

// failWorkflowAndCancel marks the workflow as failed, cancels remaining steps, and propagates to parent.
func (s *StepCallback) failWorkflowAndCancel(ctx context.Context, wfRun *domain.WorkflowRun, stepRun *domain.WorkflowStepRun) error {
	// A paused run fails with the step: its open steps are canceled below, so it would have
	// nothing to resume.
	if wfRun.Status == domain.WfStatusRunning || wfRun.Status == domain.WfStatusPaused {
		now := time.Now()
		if err := s.setWorkflowRunStatus(ctx, wfRun.ProjectID, wfRun.ID, wfRun.Status, domain.WfStatusFailed, map[string]any{"error": stepRun.Error, "finished_at": now}); err != nil {
			return fmt.Errorf("mark workflow failed: %w", err)
		}
		s.after(ctx, func(ctx context.Context) { recordWorkflowActiveRunDelta(ctx, wfRun.ProjectID, -1) })
		wfRun.Status = domain.WfStatusFailed
		wfRun.FinishedAt = &now
	}
	if err := s.cancelRemainingSteps(ctx, wfRun.ProjectID, stepRun.WorkflowRunID); err != nil {
		return fmt.Errorf("cancel remaining steps: %w", err)
	}
	return s.propagateToParent(ctx, wfRun, nil)
}

func (s *StepCallback) cancelRemainingSteps(ctx context.Context, projectID, workflowRunID string) error {
	now := time.Now()
	if _, err := s.cancelNonTerminalStepRuns(ctx, projectID, workflowRunID, now, ""); err != nil {
		return fmt.Errorf("cancel non-terminal step runs: %w", err)
	}
	return nil
}

func (s *StepCallback) skipDependentSteps(ctx context.Context, workflowRunID string, wc *wfCtx, failedStepRef string) error {
	if wc.dependents == nil {
		wc.dependents = dependentsByRef(wc.steps)
	}
	refs := descendants(wc.dependents, failedStepRef)
	if len(refs) == 0 {
		return nil
	}
	now := time.Now()
	if _, err := s.store.SkipStepRunsByRefs(ctx, workflowRunID, refs, now); err != nil {
		return fmt.Errorf("skip step runs by refs: %w", err)
	}

	return nil
}
