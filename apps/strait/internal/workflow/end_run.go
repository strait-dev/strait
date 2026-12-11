package workflow

import (
	"context"
	"fmt"
	"slices"
	"time"

	"strait/internal/domain"
	storepkg "strait/internal/store"

	"github.com/google/uuid"
	"github.com/samber/lo"
)

// A pipeline run that is ended from outside its steps (a cancel, its timeout or
// a recovery policy) is closed the same way every time: the run takes its status,
// its open steps, job runs and waits are canceled, and the pipeline run waiting
// for it as a step hears of it.

// runCloser is what closing a pipeline run writes.
type runCloser interface {
	UpdateWorkflowRunStatusScoped(ctx context.Context, scope storepkg.ProjectScope, id string, from, to domain.WorkflowRunStatus, fields map[string]any) error
	CancelNonTerminalStepRunsScoped(ctx context.Context, scope storepkg.ProjectScope, workflowRunID string, finishedAt time.Time, reason string) (int64, error)
	CancelJobRunsByWorkflowRunScoped(ctx context.Context, scope storepkg.ProjectScope, workflowRunID string, finishedAt time.Time, reason string) (int64, error)
	CancelEventTriggersByWorkflowRunScoped(ctx context.Context, scope storepkg.TenantScope, workflowRunID string) (int64, error)
}

// closedRun is a run closeRun closed, as it is now, and the status it had.
type closedRun struct {
	run  domain.WorkflowRun
	from domain.WorkflowRunStatus
}

// closeRun writes the end of run in the transaction of w, which holds the run.
func closeRun(ctx context.Context, w runCloser, run domain.WorkflowRun, end domain.WorkflowRunEnd) (closedRun, error) {
	scope, err := projectScopeOf(run.ProjectID)
	if err != nil {
		return closedRun{}, err
	}
	from, now := run.Status, time.Now()
	if err := w.UpdateWorkflowRunStatusScoped(ctx, scope, run.ID, from, end.Status, map[string]any{
		"finished_at": now,
		"error":       end.Error,
	}); err != nil {
		return closedRun{}, fmt.Errorf("end pipeline run: %w", err)
	}
	reason := end.Reason
	if reason == "" {
		reason = end.Error
	}
	if _, err := w.CancelNonTerminalStepRunsScoped(ctx, scope, run.ID, now, reason); err != nil {
		return closedRun{}, fmt.Errorf("cancel steps of the pipeline run: %w", err)
	}
	if _, err := w.CancelJobRunsByWorkflowRunScoped(ctx, scope, run.ID, now, reason); err != nil {
		return closedRun{}, fmt.Errorf("cancel runs of the pipeline run: %w", err)
	}
	if _, err := w.CancelEventTriggersByWorkflowRunScoped(ctx, scope, run.ID); err != nil {
		return closedRun{}, fmt.Errorf("cancel waits of the pipeline run: %w", err)
	}
	run.Status, run.Error, run.FinishedAt = end.Status, end.Error, &now
	return closedRun{run: run, from: from}, nil
}

// reportClosedRun tells the rest of the engine about a run closeRun closed, in
// the same transaction.
func (s *StepCallback) reportClosedRun(ctx context.Context, closed *closedRun) error {
	// Only a run that was still going counts as active: a compensating run left
	// that count when it failed.
	if closed.from == domain.WfStatusRunning || closed.from == domain.WfStatusPaused {
		s.after(ctx, func(ctx context.Context) { recordWorkflowActiveRunDelta(ctx, -1) })
	}
	if err := s.propagateToParent(ctx, &closed.run, nil); err != nil {
		return fmt.Errorf("tell the parent pipeline run: %w", err)
	}
	return nil
}

// EndRuns ends the pipeline runs among ids that belong to the project and that
// end applies to, in one transaction, and returns the ids of those it ended.
func (s *StepCallback) EndRuns(ctx context.Context, scope storepkg.ProjectScope, ids []string, end domain.WorkflowRunEnd) ([]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	requested := lo.SliceToMap(ids, func(id string) (string, struct{}) { return canonicalID(id), struct{}{} })
	var ended []string
	err := s.inTransition(ctx, func(ctx context.Context, s *StepCallback) error {
		ended = nil
		runs, err := s.store.LockWorkflowRunLineagesScoped(ctx, scope, ids)
		if err != nil {
			return fmt.Errorf("lock pipeline runs to end: %w", err)
		}
		// Every run is closed before any parent hears of it, so a parent that is
		// ended here too is not failed by its child first.
		closed := make([]closedRun, 0, len(requested))
		for i := range runs {
			// The lock covers the runs waiting for these ones too, which are not
			// ended here.
			if _, ok := requested[runs[i].ID]; !ok || !end.Applies(runs[i].Status) {
				continue
			}
			one, err := closeRun(ctx, s.store, runs[i], end)
			if err != nil {
				return err
			}
			closed = append(closed, one)
		}
		for i := range closed {
			if err := s.reportClosedRun(ctx, &closed[i]); err != nil {
				return err
			}
			ended = append(ended, closed[i].run.ID)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(ended)
	return ended, nil
}

// canonicalID is id as the database writes it back.
func canonicalID(id string) string {
	if parsed, err := uuid.Parse(id); err == nil {
		return parsed.String()
	}
	return id
}
