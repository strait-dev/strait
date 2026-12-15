package pipelines

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"

	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// A pipeline run that is ended from outside its steps (a cancel, its timeout or
// a recovery policy) is closed the same way every time: the run takes its status,
// its open steps, job runs and waits are canceled, the child runs below it are
// canceled with it, its undo starts if it has one, and the pipeline run waiting for it as a step hears of it.

// runCloser is what closing a pipeline run writes.
type runCloser interface {
	LockPipelineRunTreesScoped(ctx context.Context, scope storepkg.ProjectScope, ids []string) ([]domain.PipelineRun, error)
	UpdatePipelineRunStatusScoped(ctx context.Context, scope storepkg.ProjectScope, id string, from, to domain.PipelineRunStatus, fields map[string]any) error
	CancelNonTerminalStepRunsScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (storepkg.CanceledSteps, error)
	CancelJobRunsByPipelineRunScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (int64, error)
}

// closedRun is a run closeRun closed, as it is now.
type closedRun struct {
	run domain.PipelineRun
	// requested is a run the caller named, not one ended with its parent.
	requested bool
	// askedPeople is a run with an approval that still waits, which reportClosedRun cancels.
	askedPeople bool
}

// closeRun writes the end of run in the transaction of w, which holds the run.
func closeRun(ctx context.Context, w runCloser, run domain.PipelineRun, end domain.PipelineRunEnd) (closedRun, error) {
	scope, err := projectScopeOf(run.ProjectID)
	if err != nil {
		return closedRun{}, err
	}
	now := time.Now()
	fields := map[string]any{fieldFinishedAt: now, fieldError: end.Error}
	if end.Status == domain.WfStatusFailed {
		run.FailureReason = cmp.Or(end.FailureReason, domain.FailureReasonSystemError)
		fields[fieldFailureReason] = string(run.FailureReason)
	}
	if err := w.UpdatePipelineRunStatusScoped(ctx, scope, run.ID, run.Status, end.Status, fields); err != nil {
		return closedRun{}, fmt.Errorf("end pipeline run: %w", err)
	}
	reason := end.Reason
	if reason == "" {
		reason = end.Error
	}
	canceled, err := w.CancelNonTerminalStepRunsScoped(ctx, scope, run.ID, now, reason)
	if err != nil {
		return closedRun{}, fmt.Errorf("cancel steps of the pipeline run: %w", err)
	}
	if _, err := w.CancelJobRunsByPipelineRunScoped(ctx, scope, run.ID, now, reason); err != nil {
		return closedRun{}, fmt.Errorf("cancel runs of the pipeline run: %w", err)
	}
	run.Status, run.Error, run.FinishedAt = end.Status, end.Error, &now
	return closedRun{run: run, askedPeople: canceled.AskedPeople}, nil
}

// closeRunTrees ends, in the transaction of w, the runs among ids that belong to
// the project and that end applies to, and cancels the child runs below them.
func closeRunTrees(ctx context.Context, w runCloser, scope storepkg.ProjectScope, ids []string, end domain.PipelineRunEnd) ([]closedRun, error) {
	runs, err := w.LockPipelineRunTreesScoped(ctx, scope, ids)
	if err != nil {
		return nil, fmt.Errorf("lock pipeline runs to end: %w", err)
	}
	requested := lo.SliceToMap(ids, func(id string) (string, bool) { return canonicalID(id), true })
	childEnd := domain.PipelineRunEnd{
		Status: domain.WfStatusCanceled,
		Error:  cmp.Or(end.Reason, end.Error),
		From:   []domain.PipelineRunStatus{domain.WfStatusRunning, domain.WfStatusPaused},
	}

	var closed []closedRun
	ending := make(map[string]bool, len(runs))
	// A child is locked before its parent, so parents come first from the end.
	for i := range slices.Backward(runs) {
		run := &runs[i]
		var apply domain.PipelineRunEnd
		switch {
		case requested[run.ID] && end.Applies(run.Status):
			apply = end
		case ending[run.ParentPipelineRunID]:
			apply = childEnd
		default:
			continue
		}
		// A child run that has finished may still have a child that has not.
		ending[run.ID] = true
		if !apply.Applies(run.Status) {
			continue
		}
		one, err := closeRun(ctx, w, *run, apply)
		if err != nil {
			return nil, err
		}
		one.requested = requested[run.ID]
		closed = append(closed, one)
	}
	return closed, nil
}

// reportClosedRun tells the rest of the engine about a run closeRun closed, in
// the same transaction.
func (s *StepCallback) reportClosedRun(ctx context.Context, closed *closedRun) error {
	s.after(ctx, func(ctx context.Context) { recordPipelineActiveRunDelta(ctx, -1) })
	if closed.askedPeople {
		if err := s.cancelRunApprovals(ctx, closed.run.ProjectID, closed.run.ID); err != nil {
			return err
		}
	}
	scope, err := projectScopeOf(closed.run.ProjectID)
	if err != nil {
		return err
	}
	canceledJobs, err := s.store.ListCanceledStepJobIDsScoped(ctx, scope, closed.run.ID)
	if err != nil {
		return fmt.Errorf("read the jobs of the canceled runs: %w", err)
	}
	s.ReleaseDependents(ctx, canceledJobs...)
	if err := s.beginUndoAtEnd(ctx, &closed.run); err != nil {
		return err
	}
	if err := s.propagateToParent(ctx, &closed.run, nil); err != nil {
		return fmt.Errorf("tell the parent pipeline run: %w", err)
	}
	return nil
}

// EndRuns ends the pipeline runs among ids that belong to the project and that
// end applies to, with the child runs below them, in one transaction. It returns
// the ids of those among ids that it ended.
func (s *StepCallback) EndRuns(ctx context.Context, scope storepkg.ProjectScope, ids []string, end domain.PipelineRunEnd) ([]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var ended []string
	err := s.inTransition(ctx, func(ctx context.Context, s *StepCallback) error {
		ended = nil
		// Every run is closed before any parent hears of it, so a parent that is
		// ended here too is not failed by its child first.
		closed, err := closeRunTrees(ctx, s.store, scope, ids, end)
		if err != nil {
			return err
		}
		for i := range closed {
			if err := s.reportClosedRun(ctx, &closed[i]); err != nil {
				return err
			}
			if closed[i].requested {
				ended = append(ended, closed[i].run.ID)
			}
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
