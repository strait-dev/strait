package queue

import (
	"context"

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

// admitInsertedRuns admits the runs a batch insert reported. When the insert skipped some
// runs, only the first inserted count are admitted: the insert does not say which were
// skipped, and one batch holds the runs of one trigger.
func (q *PgQueQueue) admitInsertedRuns(ctx context.Context, tx store.DBTX, runs []*domain.JobRun, inserted int64) error {
	if inserted <= 0 {
		return nil
	}
	if inserted < int64(len(runs)) {
		runs = runs[:inserted]
	}
	return q.admitRuns(ctx, tx, runs)
}

// UsageRunAdmission returns the RunAdmission that meters runs with the Usage module. Every
// run counts once, grouped by project; a run past its first attempt is the same run and
// counts nothing.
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
