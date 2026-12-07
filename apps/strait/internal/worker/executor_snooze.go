package worker

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// maxSnoozeDelay bounds how long one snooze can park a run.
const maxSnoozeDelay = 24 * time.Hour

// snoozeWakeAt is when a snoozed run returns to the queue. A missing or past time
// means now, and a start deadline that falls first wakes the run so it can expire.
func snoozeWakeAt(run *domain.JobRun, requested *time.Time, now time.Time) time.Time {
	wake := now
	if requested != nil && requested.After(now) {
		wake = *requested
	}
	if latest := now.Add(maxSnoozeDelay); wake.After(latest) {
		wake = latest
	}
	if expires := run.ExpiresAt; expires != nil && expires.After(now) && expires.Before(wake) {
		wake = *expires
	}
	return wake
}

type snoozeTransitionState struct {
	reason string
	count  int
}

func newSnoozeTransitionState(run *domain.JobRun, reason string) snoozeTransitionState {
	return snoozeTransitionState{
		reason: reason,
		count:  nextSnoozeCount(run.Metadata),
	}
}

func nextSnoozeCount(metadata map[string]string) int {
	snoozeCount := 0
	if metadata != nil {
		if raw, ok := metadata["snooze_count"]; ok {
			if parsed, err := strconv.Atoi(raw); err == nil {
				snoozeCount = parsed
			}
		}
	}
	return snoozeCount + 1
}

func (s snoozeTransitionState) exceeds(maxSnoozeCount int) bool {
	return maxSnoozeCount > 0 && s.count > maxSnoozeCount
}

func (s snoozeTransitionState) fields() map[string]any {
	return map[string]any{
		"error":       s.reason,
		"started_at":  nil,
		"finished_at": nil,
		"metadata":    map[string]string{"snooze_count": strconv.Itoa(s.count)},
	}
}

// snoozeRun parks a run whose call cannot be made yet. It waits holding no
// worker and no concurrency slot, on the same attempt, and returns to the queue
// at its wake time.
func (e *Executor) snoozeRun(ctx context.Context, run *domain.JobRun, reason string, retryAt *time.Time) {
	state := newSnoozeTransitionState(run, reason)

	if state.exceeds(e.maxSnoozeCount) {
		e.logger.Warn("max snooze count exceeded, ending run as a system error",
			"run_id", run.ID, "job_id", run.JobID, "snooze_count", state.count)
		e.handleSystemFailure(ctx, run, fmt.Sprintf("max snooze count (%d) exceeded: %s", e.maxSnoozeCount, reason))
		return
	}

	fields := state.fields()
	fields["next_retry_at"] = new(snoozeWakeAt(run, retryAt, time.Now()))
	if err := e.store.SnoozeRunWithLock(ctx, run.ID, domain.RunStateRunning, domain.RunStateWaiting, fields); err != nil {
		if errors.Is(err, store.ErrRunLocked) {
			recordSnoozeSkipped(ctx, string(domain.RunStateRunning), snoozeSkippedReasonLocked)
			e.logger.Warn("snooze skipped: run row locked by another transaction",
				"run_id", run.ID, "job_id", run.JobID)
			return
		}
		if errors.Is(err, store.ErrRunConflict) {
			recordSnoozeSkipped(ctx, string(domain.RunStateRunning), snoozeSkippedReasonConflict)
			e.logger.Warn("snooze skipped: run no longer in expected state",
				"run_id", run.ID, "job_id", run.JobID)
			return
		}
		e.logger.Error("failed to snooze run", "run_id", run.ID, "job_id", run.JobID, "error", err)
		return
	}

	e.emit(ctx, RunLifecycleEvent{
		Type: EventSnoozed, Run: run,
		FromStatus: domain.RunStateRunning, ToStatus: domain.RunStateWaiting,
		Attempt: run.Attempt,
	})
}
