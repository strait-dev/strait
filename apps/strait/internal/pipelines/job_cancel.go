package pipelines

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// A cancel of job runs does what the end of each one does: it moves the
// pipeline step the run executed, in the transaction that cancels the run, and
// releases the runs that waited for its job once that transaction has committed.
// The same transaction cancels every unfinished run of the project below them, so
// a process that stops on the way leaves either all of them canceled or none.

const (
	reasonParentCanceled       = "parent run canceled"
	reasonParentCanceledInBulk = "parent run canceled (bulk)"
	reasonPipelineEnded        = "pipeline run ended"
	reasonParentTimedOut       = "parent run timed out"
)

// CancelJobRun cancels one job run that is in state from, as
// store.Queries.UpdateRunStatusScoped does, and the runs below it. It returns how
// many of those it canceled.
func (s *StepCallback) CancelJobRun(
	ctx context.Context,
	scope storepkg.TenantScope,
	id string,
	from domain.RunStateName,
	finishedAt time.Time,
	reason string,
) (int64, error) {
	ids := []string{id}
	return s.cancelJobRuns(ctx, scope, finishedAt, reasonParentCanceled,
		func(ctx context.Context, store CallbackStore) error { return lockJobRunTrees(ctx, store, scope, ids) },
		func(ctx context.Context, store CallbackStore) ([]string, error) {
			return ids, store.UpdateRunStatusScoped(ctx, scope, id, from, domain.RunStateCanceled, map[string]any{
				fieldFinishedAt: finishedAt,
				fieldError:      reason,
			})
		})
}

// lockJobRunTrees takes the pipeline runs whose steps the job runs execute, and
// then the job runs with the runs below them, before any of them is moved.
func lockJobRunTrees(ctx context.Context, store CallbackStore, scope storepkg.TenantScope, ids []string) error {
	if err := store.LockPipelineRunsOfJobRunsScoped(ctx, scope, ids); err != nil {
		return err
	}
	return store.LockRunTreesScoped(ctx, scope, ids)
}

// CancelJobRuns cancels the job runs among ids that have not finished, as
// store.Queries.BulkCancelRunsScoped does, and the runs below those it canceled.
func (s *StepCallback) CancelJobRuns(
	ctx context.Context,
	scope storepkg.TenantScope,
	ids []string,
	finishedAt time.Time,
	reason string,
) ([]storepkg.BulkCancelResult, error) {
	var results []storepkg.BulkCancelResult
	_, err := s.cancelJobRuns(ctx, scope, finishedAt, reasonParentCanceledInBulk,
		func(ctx context.Context, store CallbackStore) error { return lockJobRunTrees(ctx, store, scope, ids) },
		func(ctx context.Context, store CallbackStore) ([]string, error) {
			canceled, err := store.BulkCancelRunsScoped(ctx, scope, ids, finishedAt, reason)
			results = canceled
			return lo.Map(canceled, func(result storepkg.BulkCancelResult, _ int) string { return result.ID }), err
		})
	if err != nil {
		return nil, err
	}
	return results, nil
}

// CancelJobRunsByFilter cancels the job runs f selects that have not started, as
// store.Queries.BulkCancelByFilterScoped does, and the runs below them: a run that
// was resumed has not started again and may have children.
func (s *StepCallback) CancelJobRunsByFilter(
	ctx context.Context,
	scope storepkg.TenantScope,
	f storepkg.BulkCancelFilter,
	now time.Time,
	reason string,
) ([]string, error) {
	var ids []string
	_, err := s.cancelJobRuns(ctx, scope, now, reasonParentCanceledInBulk,
		func(ctx context.Context, store CallbackStore) error {
			return store.LockPipelineRunsOfBulkCancelScoped(ctx, scope, f)
		},
		func(ctx context.Context, store CallbackStore) ([]string, error) {
			canceled, err := store.BulkCancelByFilterScoped(ctx, scope, f, now, reason)
			ids = canceled
			return canceled, err
		})
	if err != nil {
		return nil, err
	}
	return ids, nil
}

// stepsNotMovedError is a cancel that failed where it moved the steps of the runs.
type stepsNotMovedError struct{ cause error }

func (e *stepsNotMovedError) Error() string { return "move steps of canceled runs: " + e.cause.Error() }

// Unwrap lets the transaction be run again after a conflict in it.
func (e *stepsNotMovedError) Unwrap() error { return e.cause }

// cancelJobRuns runs cancel, which returns the ids of the job runs it canceled,
// and in the same transaction cancels the runs below them and moves their steps. It
// returns how many runs below them it canceled. lock takes the pipeline runs of
// the steps before any job run is held. A step that cannot move does not hold the
// cancel back: the cancel then runs alone, and the step_advance timer it leaves
// moves the step.
func (s *StepCallback) cancelJobRuns(
	ctx context.Context,
	scope storepkg.TenantScope,
	finishedAt time.Time,
	childReason string,
	lock func(context.Context, CallbackStore) error,
	cancel func(context.Context, CallbackStore) ([]string, error),
) (int64, error) {
	var below storepkg.CanceledDescendants
	attempt := func(moveSteps bool) error {
		return s.inTransition(ctx, func(ctx context.Context, s *StepCallback) error {
			if err := lock(ctx, s.store); err != nil {
				return err
			}
			ids, err := cancel(ctx, s.store)
			if err != nil || len(ids) == 0 {
				return err
			}
			below, err = s.store.CancelDescendantsOfRunsScoped(ctx, scope, ids, finishedAt, childReason)
			if err != nil {
				return err
			}
			return s.settleCanceledRuns(ctx, scope, ids, below.JobIDs, moveSteps)
		})
	}

	err := attempt(true)
	if _, ok := errors.AsType[*stepsNotMovedError](err); ok {
		s.logger.Error("canceling job runs without moving their steps", "error", err)
		err = attempt(false)
	}
	if err != nil {
		return 0, err
	}
	return below.Count, nil
}

// settleCanceledRuns releases what waited for the jobs of the canceled runs and for
// jobsBelow, the jobs of the runs canceled below them, and moves the steps of the runs.
func (s *StepCallback) settleCanceledRuns(ctx context.Context, scope storepkg.TenantScope, ids, jobsBelow []string, moveSteps bool) error {
	runs, err := s.store.GetRunsByIDsScoped(ctx, scope, ids)
	if err != nil {
		return fmt.Errorf("read canceled runs: %w", err)
	}
	canceled := lo.FilterMap(ids, func(id string, _ int) (*domain.JobRun, bool) {
		return runs[id], runs[id] != nil
	})
	jobs := lo.Map(canceled, func(run *domain.JobRun, _ int) string { return run.JobID })
	s.ReleaseDependents(ctx, append(jobs, jobsBelow...)...)
	if !moveSteps {
		return nil
	}
	if err := s.moveCanceledSteps(ctx, canceled); err != nil {
		return &stepsNotMovedError{cause: err}
	}
	return nil
}

// ReleaseDependents queues the runs that wait only for one of the jobs, once the
// current transaction, if any, has committed. A cancel that does not report each
// run to OnJobRunTerminal calls it with the jobs of the runs it canceled.
func (s *StepCallback) ReleaseDependents(ctx context.Context, jobIDs ...string) {
	root := s.outside()
	for _, jobID := range lo.Uniq(jobIDs) {
		s.after(ctx, func(ctx context.Context) { root.releaseDependents(ctx, jobID) })
	}
}

// moveCanceledSteps records the ends of the steps the canceled runs executed, and wakes the undos
// whose jobs they are.
func (s *StepCallback) moveCanceledSteps(ctx context.Context, runs []*domain.JobRun) error {
	var steps []*domain.JobRun
	for _, run := range runs {
		if !s.wakeUndoOfJob(ctx, run) && run.PipelineStepRunID != "" {
			steps = append(steps, run)
		}
	}
	if len(steps) == 0 {
		return nil
	}
	return s.finishJobSteps(ctx, steps)
}
