package scheduler

import (
	"time"

	"github.com/robfig/cron/v3"

	"strait/internal/store"
)

const (
	// cronRetryBase and cronRetryMax bound how soon a fire that could not be
	// decided is tried again. A schedule is never put off past its next time.
	cronRetryBase = 2 * time.Second
	cronRetryMax  = time.Minute
)

// cronNever is where a schedule that cannot fire is parked until its definition
// changes.
var cronNever = time.Date(9999, time.January, 1, 0, 0, 0, 0, time.UTC)

// cronPlan is what a due schedule asks for.
type cronPlan struct {
	// fires says that fire is to be decided now.
	fires bool
	fire  cronFire
	// next is the first scheduled time after now.
	next time.Time
}

const (
	// cronLastDueLinearSteps bounds the forward walk from the watermark before
	// a long catch-up switches to a binary search over [lastFire, now].
	cronLastDueLinearSteps = 4
)

// normalizeCronNext turns a schedule's zero next time into cronNever.
func normalizeCronNext(next time.Time) time.Time {
	if next.IsZero() {
		return cronNever
	}
	return next
}

// planCronTimes returns the first scheduled time after now and the latest due
// time at or after watermark. The watermark is usually the next time a row
// asked to be looked at and is typically on a fire time at most one interval
// before now, so the common case costs one or two Next calls; zero and very old
// watermarks keep the full lookback.
func planCronTimes(schedule cron.Schedule, watermark, now time.Time) (next, slot time.Time) {
	if watermark.After(now) {
		// Every due time is before the watermark, so nothing can fire.
		return normalizeCronNext(schedule.Next(now)), time.Time{}
	}
	oldest := now.Add(-cronLastDueLookbacks[len(cronLastDueLookbacks)-1])
	if watermark.IsZero() || !watermark.After(oldest) {
		return normalizeCronNext(schedule.Next(now)), cronLastDue(schedule, now)
	}
	// Next is strictly after its argument, so asking from one nanosecond before
	// the watermark returns the watermark itself when it is a fire time and the
	// first fire after it otherwise.
	first := schedule.Next(watermark.Add(-time.Nanosecond))
	if first.IsZero() {
		return normalizeCronNext(schedule.Next(now)), cronLastDue(schedule, now)
	}
	if first.After(now) {
		// There is no fire in [watermark, now], so first is also the next one
		// after now.
		return first, time.Time{}
	}
	slot, next = cronLastDueFrom(schedule, first, now)
	return normalizeCronNext(next), slot
}

// cronLastDueFrom finds the latest fire at or before now given first, a known
// fire in [watermark, now]. It returns that fire and the first fire after now,
// or the zero time when the schedule has none. A short walk covers the typical
// one or two missed times; a longer catch-up binary-searches the boundary so
// the work stays logarithmic in the missed window instead of linear in the
// number of missed fires.
func cronLastDueFrom(schedule cron.Schedule, first, now time.Time) (last, next time.Time) {
	last = first
	for range cronLastDueLinearSteps {
		next = schedule.Next(last)
		if next.IsZero() || next.After(now) {
			return last, next
		}
		last = next
	}
	low, high := last, now
	for high.Sub(low) > time.Second {
		mid := low.Add(high.Sub(low) / 2)
		candidate := schedule.Next(mid)
		if candidate.IsZero() || candidate.After(now) {
			high = mid
			continue
		}
		low, last = mid, candidate
	}
	for {
		next = schedule.Next(last)
		if next.IsZero() || next.After(now) {
			return last, next
		}
		last = next
	}
}

// planSchedule reads a due schedule at now. Every scheduled time from the
// watermark on is undecided; only the latest due one is fired, and it stands for
// the ones before it. A change of the schedule itself arms the row again, which
// sets the watermark to that moment, so a time of an older expression or of a
// pause is before the watermark. Any other edit of the job or pipeline leaves the
// watermark, and with it the missed time, alone.
func planSchedule(schedule cron.Schedule, watermark, now time.Time) cronPlan {
	next, slot := planCronTimes(schedule, watermark, now)
	plan := cronPlan{next: next}
	if slot.IsZero() || slot.Before(watermark) {
		return plan
	}
	plan.fires = true
	plan.fire = cronFire{scheduledAt: slot, catchUp: now.Sub(slot) > cronOnTimeWindow}
	return plan
}

// advancedSchedule moves a decided schedule to its next time.
func advancedSchedule(s store.Schedule, next time.Time) store.ScheduleMove {
	return store.ScheduleMove{Key: s.Key, Seen: s.NextFireAt, Next: next}
}

// cronRetryDoublings is how often the delay doubles before it stays at cronRetryMax.
const cronRetryDoublings = 5

// deferredSchedule puts an undecided schedule off. The watermark is kept, so the
// next pass plans the same times again.
func deferredSchedule(s store.Schedule, now, next time.Time) store.ScheduleMove {
	delay := cronRetryMax
	if s.Attempts < cronRetryDoublings {
		delay = cronRetryBase << s.Attempts
	}
	at := now.Add(delay)
	if next.After(now) && next.Before(at) {
		at = next
	}
	watermark := s.Watermark()
	return store.ScheduleMove{Key: s.Key, Seen: s.NextFireAt, Next: at, PendingSince: &watermark, Attempts: s.Attempts + 1}
}
