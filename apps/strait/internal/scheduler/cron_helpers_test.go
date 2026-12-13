package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
)

// slotAt is the fire a leader plans for a schedule that is due at now.
func slotAt(expr, timezone string, now time.Time) cronFire {
	if schedule := parseCronSchedule(expr, timezone); schedule != nil {
		if due := cronLastDue(schedule, now); !due.IsZero() {
			return cronFire{scheduledAt: due}
		}
	}
	return cronFire{scheduledAt: now.Truncate(time.Minute)}
}

// triggerJob decides the due time of one job the way a batch of one does.
//
//nolint:gocritic // the helper takes its own copy of the job, as a batch does
func (cs *CronScheduler) triggerJob(ctx context.Context, job domain.Job) {
	cs.fireJobSlot(ctx, job, slotAt(job.Cron, job.Timezone, cs.now()))
}

//nolint:gocritic // the helper takes its own copy of the job, as a batch does
func (cs *CronScheduler) fireJobSlot(ctx context.Context, job domain.Job, fire cronFire) {
	f := newCronJobFire(&job, fire, cs.now())
	fireOnce := func() error {
		return cs.store.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
			return cs.fireJobsInTx(txCtx, tx, []*cronJobFire{f})
		})
	}
	err := fireOnce()
	// A batch sets up a missing queue route outside its transaction and runs again.
	if unprepared, ok := errors.AsType[*queue.UnpreparedRoutesError](err); ok {
		if err = cs.queue.PrepareRoutes(ctx, unprepared.RouteKeys); err == nil {
			err = fireOnce()
		}
	}
	if err != nil {
		cs.settleFailedJobFire(ctx, f, err)
		return
	}
	cs.reportJobFires(ctx, []*cronJobFire{f})
}

// triggerWorkflow decides the due time of one workflow.
func (cs *CronScheduler) triggerWorkflow(ctx context.Context, workflow domain.Workflow) {
	cs.startCronWorkflowRun(ctx, workflow, slotAt(workflow.Cron, workflow.CronTimezone, cs.now()), cs.now())
}

func fixedClock(at time.Time) func() time.Time {
	return func() time.Time { return at }
}

// setClock puts the scheduler and its fake database at one time.
func setClock(cs *CronScheduler, at time.Time) {
	cs.now = fixedClock(at)
	if clocked, ok := cs.store.(interface{ setClock(now func() time.Time) }); ok {
		clocked.setClock(cs.now)
	}
}

// fireDue runs one pass of the schedule leader.
func fireDue(t *testing.T, cs *CronScheduler) {
	t.Helper()
	_, err := cs.FireDue(context.Background())
	require.NoError(t, err)
}
