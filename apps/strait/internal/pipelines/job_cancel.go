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

// A cancel of many job runs does what the end of each one does: it moves the
// pipeline step the run executed, in the transaction that cancels the run, and
// releases the runs that waited for its job once that transaction has committed.

// CancelJobRuns cancels the job runs among ids that have not finished, as
// store.Queries.BulkCancelRunsScoped does.
func (s *StepCallback) CancelJobRuns(
	ctx context.Context,
	scope storepkg.TenantScope,
	ids []string,
	finishedAt time.Time,
	reason string,
) ([]storepkg.BulkCancelResult, error) {
	var results []storepkg.BulkCancelResult
	err := s.cancelJobRuns(ctx, scope,
		func(ctx context.Context, store CallbackStore) error {
			return store.LockPipelineRunsOfJobRunsScoped(ctx, scope, ids)
		},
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
// store.Queries.BulkCancelByFilterScoped does.
func (s *StepCallback) CancelJobRunsByFilter(
	ctx context.Context,
	scope storepkg.TenantScope,
	f storepkg.BulkCancelFilter,
	now time.Time,
	reason string,
) ([]string, error) {
	var ids []string
	err := s.cancelJobRuns(ctx, scope,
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
// and moves their steps in the same transaction. lock takes the pipeline runs of
// the steps before any job run is held. A step that cannot move does not hold the
// cancel back: the cancel then runs alone, and the step_advance timer it leaves
// moves the step.
//
//nolint:gocognit // Ends job runs and their steps; the finalize path stays whole.
func (s *StepCallback) cancelJobRuns(
	ctx context.Context,
	scope storepkg.TenantScope,
	lock func(context.Context, CallbackStore) error,
	cancel func(context.Context, CallbackStore) ([]string, error),
) error {
	attempt := func(moveSteps bool) error {
		return s.inTransition(ctx, func(ctx context.Context, s *StepCallback) error {
			if moveSteps {
				if err := lock(ctx, s.store); err != nil {
					return err
				}
			}
			ids, err := cancel(ctx, s.store)
			if err != nil || len(ids) == 0 {
				return err
			}
			runs, err := s.store.GetRunsByIDsScoped(ctx, scope, ids)
			if err != nil {
				return fmt.Errorf("read canceled runs: %w", err)
			}
			canceled := lo.FilterMap(ids, func(id string, _ int) (*domain.JobRun, bool) {
				return runs[id], runs[id] != nil
			})
			s.ReleaseDependents(ctx, lo.Map(canceled, func(run *domain.JobRun, _ int) string { return run.JobID })...)
			if !moveSteps {
				return nil
			}
			if err := s.moveCanceledSteps(ctx, canceled); err != nil {
				return &stepsNotMovedError{cause: err}
			}
			return nil
		})
	}

	err := attempt(true)
	if _, ok := errors.AsType[*stepsNotMovedError](err); !ok {
		return err
	}
	s.logger.Error("canceling job runs without moving their steps", "error", err)
	return attempt(false)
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

// moveCanceledSteps records the ends of the steps and compensations the canceled
// runs executed.
func (s *StepCallback) moveCanceledSteps(ctx context.Context, runs []*domain.JobRun) error {
	var steps []*domain.JobRun
	for _, run := range runs {
		handled, err := s.handleCompensationJobTerminal(ctx, run)
		if err != nil {
			return err
		}
		if !handled && run.PipelineStepRunID != "" {
			steps = append(steps, run)
		}
	}
	if len(steps) == 0 {
		return nil
	}
	return s.finishJobSteps(ctx, steps)
}
