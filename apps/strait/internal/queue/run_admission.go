package queue

import (
	"context"
	"errors"
	"slices"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

// RunAdmission counts and limits new runs. The queue calls it inside the transaction
// that inserts the runs, after the insert, so a refusal or a later failure rolls the runs
// back with their meter and an idempotent repeat that inserts nothing is never counted.
// A non-nil error aborts the enqueue and reaches the caller unchanged.
type RunAdmission func(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error

// RunCounter prepares the count of one new run for the statement that creates it, so that
// admitting the run costs no round trip of its own. A nil count with ok means the run counts
// nothing, and ok false means RunAdmission has to decide.
type RunCounter func(ctx context.Context, run *domain.JobRun) (count *usage.Count, ok bool, err error)

func (q *PgQueQueue) countRun(ctx context.Context, run *domain.JobRun) (*usage.Count, bool, error) {
	if q.cfg.RunAdmission == nil {
		return nil, true, nil
	}
	if q.cfg.RunCounter == nil {
		return nil, false, nil
	}
	return q.cfg.RunCounter(ctx, run)
}

func (q *PgQueQueue) admitRuns(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
	if q.cfg.RunAdmission == nil || len(runs) == 0 {
		return nil
	}
	return q.cfg.RunAdmission(ctx, tx, runs)
}

// UsageRunAdmission returns the RunAdmission that meters runs with the Usage module. Every
// run counts once, grouped by project; a run past its first attempt is the same run and
// counts nothing. Projects are taken in id order, because an admission locks the limit of its
// project until the transaction ends: two batches of the same projects would otherwise wait for
// each other (specs/usage-admit-order).
func UsageRunAdmission(svc *usage.Service) RunAdmission {
	return func(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
		counts := make(map[string]int64)
		order := make([]string, 0, 1)
		for _, run := range runs {
			if run == nil || run.Attempt > 1 {
				continue
			}
			if _, seen := counts[run.ProjectID]; !seen {
				order = append(order, run.ProjectID)
			}
			counts[run.ProjectID]++
		}
		slices.Sort(order)
		for _, projectID := range order {
			if _, err := svc.Admit(ctx, tx, projectID, usage.MeterRuns, counts[projectID]); err != nil {
				return err
			}
		}
		return nil
	}
}

// UsageRunCounter is UsageRunAdmission for one run, in the statement that creates it.
func UsageRunCounter(svc *usage.Service) RunCounter {
	return func(ctx context.Context, run *domain.JobRun) (*usage.Count, bool, error) {
		if run.Attempt > 1 {
			return nil, true, nil
		}
		return svc.Prepare(ctx, run.ProjectID, usage.MeterRuns, 1)
	}
}

// UsageChildMeter returns the meter of the children that workflow invokes start, which the store inserts without
// the queue. They count as UsageRunAdmission counts a run, in one admission for the children of a project.
func UsageChildMeter(svc *usage.Service) store.WorkflowChildMeter {
	return func(ctx context.Context, tx store.DBTX, projectID string, children int64) (*store.WorkflowChildRefusal, error) {
		_, err := svc.Admit(ctx, tx, projectID, usage.MeterRuns, children)
		if over, ok := errors.AsType[*usage.OverLimitError](err); ok {
			return &store.WorkflowChildRefusal{
				Limit: over.Kind, Max: over.Limit, Room: max(over.Limit-over.Used, 0), ResetAt: over.ResetAt,
			}, nil
		}
		return nil, err
	}
}
