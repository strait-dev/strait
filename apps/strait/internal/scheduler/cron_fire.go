package scheduler

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"strait/internal/domain"

	"github.com/robfig/cron/v3"
)

// A fire is one scheduled time of one schedule. Its key is claimed in Postgres
// in the same transaction that creates its run, so a process that dies mid-fire
// leaves either both or neither. Every load then replays the latest scheduled
// time of each schedule: a claimed key makes that a no-op, and an unclaimed one
// starts the one run that stands for every time that was missed.

const (
	// cronOnTimeWindow is how late a fire may be and still count as on time.
	// A load that runs next to the timer of the same fire time, in this process
	// or another, therefore marks the run the same way the timer would.
	cronOnTimeWindow = 15 * time.Second

	// cronTimerSlack covers a timer that wakes just before its scheduled time.
	cronTimerSlack = time.Second

	// cronWorkflowFireLease is how long a workflow fire holds its key before
	// the run is known to exist. A workflow run is not created in the claiming
	// transaction, so a dead process must release the key for the replay.
	cronWorkflowFireLease = 2 * time.Minute
)

// Run metadata keys written on a run that a schedule started.
const (
	cronMetaScheduledAt = domain.ReservedRunMetadataPrefix + "scheduled_at"
	cronMetaCatchUp     = domain.ReservedRunMetadataPrefix + "catch_up"
)

// Workflow run tags written on a run that a schedule started.
const (
	cronTagFireKey     = "cron_fire_key"
	cronTagScheduledAt = "cron_scheduled_at"
	cronTagCatchUp     = "cron_catch_up"
)

type cronFire struct {
	scheduledAt time.Time
	// catchUp marks a run that stands for a time the scheduler missed.
	catchUp bool
}

// cronFireKey identifies one scheduled time of one schedule. A schedule is the
// job or workflow that carries the cron expression, so its ID also fixes the
// environment; the claim itself is scoped by project.
func cronFireKey(scheduleID string, scheduledAt time.Time) string {
	return "schedule:" + scheduleID + ":" + scheduledAt.UTC().Truncate(time.Minute).Format(time.RFC3339)
}

// cronFireDedupeTTL outlives the 24 hour idempotency window with a margin.
func cronFireDedupeTTL() time.Duration {
	return 25 * time.Hour
}

// cronFireTTL keeps a claim for the dedupe window, and longer when the next
// fire time is further away: a load replays the latest scheduled time, so that
// time must stay claimed for as long as it is the latest.
func cronFireTTL(schedule cron.Schedule, scheduledAt, now time.Time) time.Duration {
	ttl := cronFireDedupeTTL()
	if schedule == nil {
		return ttl
	}
	if next := schedule.Next(scheduledAt); !next.IsZero() {
		ttl = max(ttl, next.Sub(now)+time.Hour)
	}
	return ttl
}

// cronLastDueLookbacks widen until one holds a fire time; the last one covers a
// 29 February schedule.
var cronLastDueLookbacks = [...]time.Duration{
	time.Hour,
	26 * time.Hour,
	32 * 24 * time.Hour,
	367 * 24 * time.Hour,
	5 * 366 * 24 * time.Hour,
}

// cronLastDue returns the latest fire time of schedule at or before now, or the
// zero time when it has none within the last five years.
func cronLastDue(schedule cron.Schedule, now time.Time) time.Time {
	due := func(after time.Time) (time.Time, bool) {
		next := schedule.Next(after)
		return next, !next.IsZero() && !next.After(now)
	}
	for _, lookback := range cronLastDueLookbacks {
		low := now.Add(-lookback)
		last, found := due(low)
		if !found {
			continue
		}
		for high := now; high.Sub(low) > time.Second; {
			mid := low.Add(high.Sub(low) / 2)
			if next, ok := due(mid); ok {
				low, last = mid, next
			} else {
				high = mid
			}
		}
		for {
			next, ok := due(last)
			if !ok {
				return last
			}
			last = next
		}
	}
	return time.Time{}
}

// parseCronSchedule returns the schedule an entry registers for the expression,
// or nil when the expression or time zone is invalid.
func parseCronSchedule(expr, timezone string) cron.Schedule {
	spec, err := cronExpressionWithValidatedTimezone(expr, timezone)
	if err != nil || spec == "" {
		return nil
	}
	schedule, err := newTrigDSTParser().Parse(spec)
	if err != nil {
		return nil
	}
	return schedule
}

// timerFire is the fire that the cron timer is running now.
func (cs *CronScheduler) timerFire(schedule cron.Schedule) cronFire {
	now := cs.now()
	if schedule != nil {
		if due := cronLastDue(schedule, now.Add(cronTimerSlack)); !due.IsZero() {
			return cronFire{scheduledAt: due}
		}
	}
	return cronFire{scheduledAt: now.Truncate(time.Minute)}
}

// missedFire returns the fire a load has to replay for a schedule, if any.
// activeSince is the last change to the schedule's definition: a time before it
// belongs to an older expression, or to a paused or disabled period, and is
// never replayed.
func (cs *CronScheduler) missedFire(scheduleID string, schedule cron.Schedule, activeSince time.Time) (cronFire, bool) {
	if schedule == nil || activeSince.IsZero() {
		return cronFire{}, false
	}
	now := cs.now()
	due := cronLastDue(schedule, now)
	if due.IsZero() || !due.After(activeSince) || !due.After(cs.handledThrough(scheduleID)) {
		return cronFire{}, false
	}
	return cronFire{scheduledAt: due, catchUp: now.Sub(due) > cronOnTimeWindow}, true
}

// replayMissedFires starts one run for the latest unclaimed fire time of every
// loaded schedule.
func (cs *CronScheduler) replayMissedFires(ctx context.Context, jobs []domain.Job, workflows []domain.Workflow) {
	for _, job := range jobs {
		if ctx.Err() != nil {
			return
		}
		schedule := parseCronSchedule(job.Cron, job.Timezone)
		if fire, ok := cs.missedFire(job.ID, schedule, job.UpdatedAt); ok {
			cs.fireJob(ctx, job, fire)
		}
	}
	for _, workflow := range workflows {
		if ctx.Err() != nil {
			return
		}
		schedule := parseCronSchedule(workflow.Cron, workflow.CronTimezone)
		if fire, ok := cs.missedFire(workflow.ID, schedule, workflow.UpdatedAt); ok {
			cs.fireWorkflow(ctx, workflow, fire)
		}
	}
}

// handledThrough is the latest fire time of a schedule that this process has
// seen claimed. It only saves a claim attempt; Postgres holds the truth.
func (cs *CronScheduler) handledThrough(scheduleID string) time.Time {
	cs.handledMu.Lock()
	defer cs.handledMu.Unlock()
	return cs.handled[scheduleID]
}

func (cs *CronScheduler) markHandled(scheduleID string, scheduledAt time.Time) {
	cs.handledMu.Lock()
	defer cs.handledMu.Unlock()
	if scheduledAt.After(cs.handled[scheduleID]) {
		cs.handled[scheduleID] = scheduledAt
	}
}

// cronRunMetadata records which scheduled time a run stands for.
func cronRunMetadata(fire cronFire) map[string]string {
	metadata := map[string]string{cronMetaScheduledAt: fire.scheduledAt.UTC().Format(time.RFC3339)}
	if fire.catchUp {
		metadata[cronMetaCatchUp] = strconv.FormatBool(true)
	}
	return metadata
}

func cronWorkflowTags(fireKey string, fire cronFire) map[string]string {
	tags := map[string]string{
		cronTagFireKey:     fireKey,
		cronTagScheduledAt: fire.scheduledAt.UTC().Format(time.RFC3339),
	}
	if fire.catchUp {
		tags[cronTagCatchUp] = strconv.FormatBool(true)
	}
	return tags
}

// recordCronClaim claims a fire that was decided without a run, so no load
// replays it.
func (cs *CronScheduler) recordCronClaim(ctx context.Context, projectID, fireKey string, ttl time.Duration) {
	if _, err := cs.store.TryAcquireCronFire(ctx, projectID, fireKey, ttl); err != nil {
		slog.Warn("failed to record skipped cron fire", "project_id", projectID, "fire_key", fireKey, "error", err)
	}
}
