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
			// A take holds the admission lock before it hands out a schedule.
			if tx != nil {
				if err := store.LockProjectsAdmission(txCtx, tx, []string{job.ProjectID}); err != nil {
					return err
				}
			}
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

func newCronJobFire(job *domain.Job, fire cronFire, now time.Time) *cronJobFire {
	f := &cronJobFire{}
	schedule := scheduleOfJob(job)
	f.init(&schedule, parseCronSchedule(job.Cron, job.Timezone), fire, now)
	return f
}

// startCronPipelineRun fires one time of the schedule of a pipeline, whose row asked to be looked at then.
func (cs *CronScheduler) startCronPipelineRun(ctx context.Context, pipeline domain.Pipeline, fire cronFire, now time.Time) bool {
	schedule := scheduleOfPipeline(&pipeline)
	schedule.NextFireAt = fire.scheduledAt
	_, decided := cs.startScheduledRun(ctx, &schedule, fire, now)
	return decided
}

// triggerPipeline decides the due time of one pipeline.
func (cs *CronScheduler) triggerPipeline(ctx context.Context, pipeline domain.Pipeline) {
	cs.startCronPipelineRun(ctx, pipeline, slotAt(pipeline.Cron, pipeline.CronTimezone, cs.now()), cs.now())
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
