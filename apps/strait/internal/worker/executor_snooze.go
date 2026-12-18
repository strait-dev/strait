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

// snoozeWakeAt is when a snoozed run returns to the queue, by the clock of this process. A
// missing or past time means now. A run's start deadline is not weighed here: the store holds the
// wake time to it, in the database's terms.
func snoozeWakeAt(requested *time.Time, now time.Time) time.Time {
	wake := now
	if requested != nil && requested.After(now) {
		wake = *requested
	}
	if latest := now.Add(maxSnoozeDelay); wake.After(latest) {
		wake = latest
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
		fieldError:      s.reason,
		fieldStartedAt:  nil,
		fieldFinishedAt: nil,
		"metadata":      map[string]string{"snooze_count": strconv.Itoa(s.count)},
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

	e.moveToWaiting(ctx, run, state.fields(), retryAt)
}

// waitRun is snoozeRun for a wait that says nothing about the run, such as a
// full or closed endpoint. It spends no snooze budget, so however long the
// endpoint takes, a backlog is not ended as a system error. The run still
// expires at its start deadline.
func (e *Executor) waitRun(ctx context.Context, run *domain.JobRun, reason string, retryAt *time.Time) {
	e.moveToWaiting(ctx, run, waitFields(reason), retryAt)
}

func waitFields(reason string) map[string]any {
	return map[string]any{
		fieldError:      reason,
		fieldStartedAt:  nil,
		fieldFinishedAt: nil,
	}
}

func (e *Executor) moveToWaiting(ctx context.Context, run *domain.JobRun, fields map[string]any, retryAt *time.Time) {
	err := e.moveUnsent(ctx, func(ctx context.Context) error {
		return e.writeWaiting(ctx, run, fields, retryAt)
	})
	e.finishSnooze(ctx, run, domain.RunStateWaiting, err)
}

func (e *Executor) writeWaiting(ctx context.Context, run *domain.JobRun, fields map[string]any, retryAt *time.Time) error {
	fields[fieldNextRetryAt] = new(snoozeWakeAt(retryAt, time.Now()))
	// A start deadline that falls first wakes the run, so that it can expire.
	fields["next_retry_before_expiry"] = true
	return e.store.SnoozeRunWithLock(ctx, run.ID, domain.RunStateRunning, domain.RunStateWaiting, fields)
}

const (
	// unsentMoveWindow is how long moveUnsent tries. With one missed heartbeat before it, it stays under
	// the default STALE_THRESHOLD, after which the run is recovered at the price of an attempt.
	unsentMoveWindow = 10 * time.Second
	// unsentMoveTry bounds one try, so that a database that says nothing does not use up the window.
	unsentMoveTry = 3 * time.Second
)

// waitUnsent is waitRun for a run whose call reached no worker, for wait from the try that is written.
// The caller keeps the heartbeat of the run registered (specs/unsentcall).
func (e *Executor) waitUnsent(ctx context.Context, run *domain.JobRun, reason string, wait time.Duration) {
	err := e.moveUnsent(ctx, func(ctx context.Context) error {
		retryAt := time.Now().Add(wait)
		return e.writeWaiting(ctx, run, waitFields(reason), &retryAt)
	})
	e.finishSnooze(ctx, run, domain.RunStateWaiting, err)
}

// moveUnsent calls move, which hands back a run that was not called, until the database answers it, for
// at most unsentMoveWindow. A run left running is taken for lost and loses an attempt. The claim in ctx
// keeps a late try off a run that another executor holds, and a try after one that committed is a
// conflict.
func (e *Executor) moveUnsent(ctx context.Context, move func(ctx context.Context) error) error {
	window, cancel := context.WithTimeout(ctx, unsentMoveWindow)
	defer cancel()
	for waits := 0; ; waits++ {
		try, stop := context.WithTimeout(window, unsentMoveTry)
		err := move(try)
		stop()
		// The server may still hold the row for a try that was cut.
		again := store.AuditWriteUnanswered(err) || waits > 0 && errors.Is(err, store.ErrRunLocked)
		if !again || !e.waitForNextTry(window, waits) {
			return err
		}
	}
}

// waitForNextTry reports false when ctx or the drain of the executor ended first.
func (e *Executor) waitForNextTry(ctx context.Context, waits int) bool {
	timer := time.NewTimer(store.AuditRetryDelays[min(waits, len(store.AuditRetryDelays)-1)])
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-e.drained:
		return false
	case <-timer.C:
		return true
	}
}

// holdAtGate keeps a run whose endpoint's gate is closed until the gate lets it
// through. It spends no attempt and no snooze budget. A queue that cannot hold
// runs behind a gate gets a wait until the next probe is due instead.
func (e *Executor) holdAtGate(ctx context.Context, run *domain.JobRun, gate, reason string, probeAt *time.Time) {
	if e.gates == nil {
		e.waitRun(ctx, run, reason, probeAt)
		return
	}
	err := e.moveUnsent(ctx, func(ctx context.Context) error {
		return e.gates.ParkBehindGate(ctx, run, gate, reason)
	})
	e.finishSnooze(ctx, run, domain.RunStateQueued, err)
}

// finishSnooze reports a move of a run that was not called into state to. A
// failed write leaves the run claimed for stale run recovery.
func (e *Executor) finishSnooze(ctx context.Context, run *domain.JobRun, to domain.RunStateName, err error) {
	switch {
	case err == nil:
		e.emit(ctx, RunLifecycleEvent{
			Type: EventSnoozed, Run: run,
			FromStatus: domain.RunStateRunning, ToStatus: to,
			Attempt: run.Attempt,
		})
	case errors.Is(err, store.ErrRunLocked):
		recordSnoozeSkipped(ctx, string(domain.RunStateRunning), snoozeSkippedReasonLocked)
		e.logger.Warn("snooze skipped: run row locked by another transaction",
			"run_id", run.ID, "job_id", run.JobID)
	case errors.Is(err, store.ErrRunConflict):
		recordSnoozeSkipped(ctx, string(domain.RunStateRunning), snoozeSkippedReasonConflict)
		e.logger.Warn("snooze skipped: run no longer in expected state",
			"run_id", run.ID, "job_id", run.JobID)
	default:
		e.logger.Error("failed to snooze run", "run_id", run.ID, "job_id", run.JobID, "error", err)
	}
}
