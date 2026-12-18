package pipelines

import (
	"context"
	"errors"
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
)

// A pipeline event that fails is tried again by the timer driver: a timer keeps
// its own row, and a step transition that rolled back gets a step_advance timer.
// After the last retry the event is a dead letter until someone replays it, so
// an event that cannot be applied stops neither its neighbors nor itself from
// being seen.

const (
	// maxRetries is how often a failed pipeline event is tried again before it
	// becomes a dead letter.
	maxRetries = 10
	// retryBase and retryCap bound the backoff between tries.
	retryBase = time.Second
	retryCap  = 5 * time.Minute
	// retryRecordTimeout bounds recording a retry for a caller that is already
	// canceled.
	retryRecordTimeout = 5 * time.Second
	// storageRetryDelay is how soon an event that needs object storage, which did not answer, is tried again.
	storageRetryDelay = 30 * time.Second
)

// retryDelay doubles from one second per failed attempt, up to five minutes.
func retryDelay(attempt int) time.Duration {
	delay := retryBase
	for i := 1; i < attempt && delay < retryCap; i++ {
		delay *= 2
	}
	return min(delay, retryCap)
}

// retryAfter says how many attempts a failure uses up and how long to wait, for
// an event that already used attempts. A project over its enqueue rate limit is
// waiting its turn and uses none, and neither does one that object storage does not
// answer: an outage longer than the retries must not end in dead letters.
func retryAfter(attempts int, cause error) (failures int, delay time.Duration) {
	if throttled, ok := queue.AsThrottled(cause); ok {
		return 0, min(max(throttled.RetryAfter, retryBase), retryCap)
	}
	if storageDown(cause) {
		return 0, storageRetryDelay
	}
	return 1, retryDelay(attempts + 1)
}

// scheduleStepRetry records a transition that rolled back. Inside a transition
// it does nothing: the transaction is lost and whoever owns it retries.
func (s *StepCallback) scheduleStepRetry(ctx context.Context, stepRunIDs []string, cause error) {
	if s.effects != nil {
		return
	}
	failures, delay := retryAfter(0, cause)
	// A caller that gave up says nothing about the event.
	if errors.Is(cause, context.Canceled) {
		failures = 0
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), retryRecordTimeout)
	defer cancel()
	if err := s.store.RetryStepAdvances(ctx, stepRunIDs, failures, cause.Error(), delay); err != nil {
		// The repair sweep finds the step later.
		s.logger.Error("failed to schedule a retry of a step transition", "step_run_ids", stepRunIDs, "error", err)
	}
}

// retryStepAdvance runs the transition a step_advance timer stands for, from the
// rows as they are now. q and callback are bound to the transaction that took
// the timer.
func retryStepAdvance(ctx context.Context, q *store.Queries, callback *StepCallback, stepRunID string) error {
	wfRun, step, err := q.LockPipelineStep(ctx, stepRunID)
	if err != nil {
		return err
	}
	if step == nil {
		return nil
	}
	if step.Status == domain.StepRunning && step.JobRunID != "" {
		run, err := q.GetRun(ctx, step.JobRunID)
		if errors.Is(err, store.ErrRunNotFound) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("load the run of a step: %w", err)
		}
		if !run.Status.IsFinal() {
			return nil
		}
		return callback.OnJobRunTerminal(ctx, run)
	}
	return callback.ReconcilePipelineRun(ctx, wfRun.ID) //nolint:nilaway // lockStep returns the run with its step, and step is not nil here.
}
