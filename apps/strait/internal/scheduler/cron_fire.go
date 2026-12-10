package scheduler

import (
	"context"
	"strconv"
	"sync"
	"time"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"

	"github.com/robfig/cron/v3"
)

// A fire is one scheduled time of one schedule. Its key is claimed in Postgres
// in the same transaction that creates its run and moves the schedule on, so a
// process that dies mid-fire leaves either all of it or none. A schedule that is
// still due is fired by whoever leads next: a claimed key makes that a no-op,
// and an unclaimed one starts the one run that stands for every missed time.

const (
	// cronOnTimeWindow is how late a fire may be and still count as on time.
	cronOnTimeWindow = 15 * time.Second

	// cronWorkflowFireLease is how long a workflow fire holds its key before
	// the run is known to exist. A workflow run is not created in the claiming
	// transaction, so a dead process must release the key for the retry.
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
// fire time is further away: a schedule armed from an older definition plans the
// latest scheduled time again, so that time stays claimed while it is the latest.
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

// parsedSchedules remembers parsed expressions. Most schedules share a few
// expressions, and reading one with its time zone costs more than the planning
// that follows. A cron.Schedule is read only, so one value serves every caller.
var parsedSchedules = newScheduleCache(parsedScheduleLimit)

// parsedScheduleLimit bounds the cache. A full cache is emptied, which costs
// one parse for each expression that is asked for again.
const parsedScheduleLimit = 8192

type scheduleCache struct {
	mu    sync.Mutex
	limit int
	byKey map[scheduleCacheKey]cron.Schedule
}

type scheduleCacheKey struct{ expr, timezone string }

func newScheduleCache(limit int) *scheduleCache {
	return &scheduleCache{limit: limit, byKey: make(map[scheduleCacheKey]cron.Schedule)}
}

// get returns the schedule of the expression, parsing it when it is not
// remembered. An expression that cannot be read is remembered as nil.
func (c *scheduleCache) get(expr, timezone string) cron.Schedule {
	key := scheduleCacheKey{expr: expr, timezone: timezone}
	c.mu.Lock()
	schedule, ok := c.byKey[key]
	c.mu.Unlock()
	if ok {
		return schedule
	}
	schedule = parseCronScheduleUncached(expr, timezone)
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.byKey) >= c.limit {
		clear(c.byKey)
	}
	c.byKey[key] = schedule
	return schedule
}

// parseCronSchedule returns the schedule of the expression, or nil when the
// expression or time zone is invalid.
func parseCronSchedule(expr, timezone string) cron.Schedule {
	return parsedSchedules.get(expr, timezone)
}

func parseCronScheduleUncached(expr, timezone string) cron.Schedule {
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

// dropCronFire claims a fire refused by a transaction that rolled back, so it is
// not fired later, and records the drop with the claim.
func (cs *CronScheduler) dropCronFire(ctx context.Context, f *cronJobFire, reason string) error {
	return cs.withCronFireTx(ctx, func(ctx context.Context, tx store.DBTX) error {
		claimed, err := cs.store.TryAcquireCronFire(ctx, f.job.ProjectID, f.key, f.ttl)
		if err != nil || !claimed {
			return err
		}
		return runs.PublishRejections(ctx, tx, jobFireRejection(f, reason))
	})
}
