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
// its open steps, job runs and waits are canceled, the child runs below it and the
// runs its steps started by themselves are canceled with it, its undo starts if it
// has one, and the pipeline run waiting for it as a step hears of it.

// runCloser is what closing a pipeline run writes.
type runCloser interface {
	stepTreeCanceler
	LockPipelineRunTreesScoped(ctx context.Context, scope storepkg.ProjectScope, ids []string) ([]domain.PipelineRun, error)
	UpdatePipelineRunStatusScoped(ctx context.Context, scope storepkg.ProjectScope, id string, from, to domain.PipelineRunStatus, fields map[string]any) error
	CancelNonTerminalStepRunsScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (storepkg.CanceledSteps, error)
	CancelJobRunsByPipelineRunScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (int64, error)
}

// stepTreeCanceler ends the runs that the job runs of steps started.
type stepTreeCanceler interface {
	ListStepJobRunIDsScoped(ctx context.Context, scope storepkg.ProjectScope, pipelineRunIDs []string) ([]string, error)
	LockRunTreesScoped(ctx context.Context, scope storepkg.TenantScope, ids []string) error
	CancelDescendantsOfRunsScoped(ctx context.Context, scope storepkg.TenantScope, parentIDs []string, finishedAt time.Time, reason string) (storepkg.CanceledDescendants, error)
}

// lockStepTrees locks the job runs of the steps of the pipeline runs, which the caller holds, with every
// run below them, before any of them is moved (specs/lockorder, CancelLocksTreeFirst). It returns the job
// runs: no step starts another one while the pipeline runs are held.
func lockStepTrees(ctx context.Context, w stepTreeCanceler, scope storepkg.ProjectScope, pipelineRunIDs []string) ([]string, error) {
	jobRuns, err := w.ListStepJobRunIDsScoped(ctx, scope, pipelineRunIDs)
	if err != nil || len(jobRuns) == 0 {
		return nil, err
	}
	if err := w.LockRunTreesScoped(ctx, scope, jobRuns); err != nil {
		return nil, err
	}
	return jobRuns, nil
}

// cancelBelowSteps cancels the runs that the job runs of ended steps started, also those of a job run that
// had finished (specs/cancel-tree). It follows the cancel of the job runs: until then one may start another.
// It returns the jobs of the runs it canceled.
func cancelBelowSteps(ctx context.Context, w stepTreeCanceler, scope storepkg.ProjectScope, jobRuns []string, now time.Time) ([]string, error) {
	if len(jobRuns) == 0 {
		return nil, nil
	}
	below, err := w.CancelDescendantsOfRunsScoped(ctx, scope, jobRuns, now, reasonPipelineEnded)
	if err != nil {
		return nil, fmt.Errorf("cancel runs below the steps of the pipeline run: %w", err)
	}
	return below.JobIDs, nil
}

// closedRun is a run closeRun closed, as it is now.
type closedRun struct {
	run domain.PipelineRun
	// jobsBelow are the jobs of the runs canceled below the steps. The first run of a tree carries those of all.
	jobsBelow []string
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
	closing := pendingEnds(runs, requested, end)
	if len(closing) == 0 {
		return nil, nil
	}

	jobRuns, err := lockStepTrees(ctx, w, scope, lo.Map(closing, func(p pendingEnd, _ int) string { return p.run.ID }))
	if err != nil {
		return nil, fmt.Errorf("lock runs of the pipeline runs to end: %w", err)
	}
	closed := make([]closedRun, 0, len(closing))
	for i := range closing {
		one, err := closeRun(ctx, w, closing[i].run, closing[i].end)
		if err != nil {
			return nil, err
		}
		one.requested = requested[one.run.ID]
		closed = append(closed, one)
	}
	if closed[0].jobsBelow, err = cancelBelowSteps(ctx, w, scope, jobRuns, time.Now()); err != nil {
		return nil, err
	}
	return closed, nil
}

// pendingEnd is a locked run and the end it takes.
type pendingEnd struct {
	run domain.PipelineRun
	end domain.PipelineRunEnd
}

// pendingEnds returns the runs among the locked ones that end, parents first: those that were requested
// and that end applies to, and the child runs below them.
func pendingEnds(runs []domain.PipelineRun, requested map[string]bool, end domain.PipelineRunEnd) []pendingEnd {
	childEnd := domain.PipelineRunEnd{
		Status: domain.WfStatusCanceled,
		Error:  cmp.Or(end.Reason, end.Error),
		From:   []domain.PipelineRunStatus{domain.WfStatusRunning, domain.WfStatusPaused},
	}

	var closing []pendingEnd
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
		closing = append(closing, pendingEnd{run: *run, end: apply})
	}
	return closing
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
	s.ReleaseDependents(ctx, append(canceledJobs, closed.jobsBelow...)...)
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

// CancelBelow cancels what is unfinished below a canceled pipeline run of the project: the job runs of its steps, the
// child pipeline runs and the runs its steps started. A cancel ends all of them with the run, so there is nothing
// left unless the run was canceled another way. It returns how many runs it canceled.
func (s *StepCallback) CancelBelow(ctx context.Context, scope storepkg.ProjectScope, id string) (int64, error) {
	var below int64
	err := s.inTransition(ctx, func(ctx context.Context, s *StepCallback) error {
		below = 0
		locked, err := s.store.LockPipelineRunTreesScoped(ctx, scope, []string{id})
		if err != nil {
			return fmt.Errorf("lock pipeline runs below a canceled one: %w", err)
		}
		under := runsUnderCanceled(locked, id)
		if len(under) == 0 {
			return nil
		}
		jobRuns, err := lockStepTrees(ctx, s.store, scope, lo.Map(under, func(p pendingEnd, _ int) string { return p.run.ID }))
		if err != nil {
			return fmt.Errorf("lock runs below a canceled pipeline run: %w", err)
		}
		if below, err = s.cancelUnder(ctx, scope, under, jobRuns); err != nil {
			return fmt.Errorf("cancel runs below a canceled pipeline run: %w", err)
		}
		return nil
	})
	return below, err
}

// cancelUnder cancels the unfinished job runs of the first run of under, which is canceled, the unfinished runs among
// the others, and the runs that jobRuns, the job runs of all their steps, started. It returns how many it canceled.
func (s *StepCallback) cancelUnder(ctx context.Context, scope storepkg.ProjectScope, under []pendingEnd, jobRuns []string) (int64, error) {
	now := time.Now()
	below, err := s.store.CancelJobRunsByPipelineRunScoped(ctx, scope, under[0].run.ID, now, reasonPipelineEnded)
	if err != nil {
		return 0, err
	}
	var closed []closedRun
	for i := range under {
		if !under[i].end.Applies(under[i].run.Status) {
			continue
		}
		one, err := closeRun(ctx, s.store, under[i].run, under[i].end)
		if err != nil {
			return 0, err
		}
		closed = append(closed, one)
	}
	if len(jobRuns) > 0 {
		spawned, err := s.store.CancelDescendantsOfRunsScoped(ctx, scope, jobRuns, now, reasonPipelineEnded)
		if err != nil {
			return 0, err
		}
		below += spawned.Count
		s.ReleaseDependents(ctx, spawned.JobIDs...)
	}
	for i := range closed {
		if err := s.reportClosedRun(ctx, &closed[i]); err != nil {
			return 0, err
		}
	}
	return below + int64(len(closed)), nil
}

// runsUnderCanceled returns the canceled run id and the runs below it, parents first, with the end that cancels
// them. It returns none when the run is not among the locked ones or not canceled.
func runsUnderCanceled(locked []domain.PipelineRun, id string) []pendingEnd {
	end := domain.PipelineRunEnd{Status: domain.WfStatusCanceled, Error: reasonPipelineEnded}
	var under []pendingEnd
	in := make(map[string]bool, len(locked))
	// A child is locked before its parent, so parents come first from the end.
	for i := range slices.Backward(locked) {
		run := &locked[i]
		self := run.ID == canonicalID(id) && run.Status == domain.WfStatusCanceled
		if self || in[run.ParentPipelineRunID] {
			in[run.ID] = true
			under = append(under, pendingEnd{run: *run, end: end})
		}
	}
	return under
}

// canonicalID is id as the database writes it back.
func canonicalID(id string) string {
	if parsed, err := uuid.Parse(id); err == nil {
		return parsed.String()
	}
	return id
}
