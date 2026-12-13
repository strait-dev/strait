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

// planSchedule reads a due schedule at now. Every scheduled time from the
// watermark on is undecided; only the latest due one is fired, and it stands for
// the ones before it. definitionChanged is the last change to the job or
// workflow: a missed time before it belongs to an older definition and is not
// fired.
func planSchedule(schedule cron.Schedule, watermark, definitionChanged, now time.Time) cronPlan {
	plan := cronPlan{next: schedule.Next(now)}
	if plan.next.IsZero() {
		plan.next = cronNever
	}
	slot := cronLastDue(schedule, now)
	if slot.IsZero() || slot.Before(watermark) {
		return plan
	}
	catchUp := now.Sub(slot) > cronOnTimeWindow
	if catchUp && !slot.After(definitionChanged) {
		return plan
	}
	plan.fires = true
	plan.fire = cronFire{scheduledAt: slot, catchUp: catchUp}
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
