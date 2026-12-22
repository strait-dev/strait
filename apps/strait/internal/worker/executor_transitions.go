package worker

import (
	"encoding/json"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

type successfulRunTransition struct {
	to       domain.RunStateName
	fields   store.RunFields
	finished time.Time
	execDur  time.Duration
	started  bool
}

func (e *Executor) newSuccessfulRunTransition(
	run *domain.JobRun,
	result json.RawMessage,
	execTrace *domain.ExecutionTrace,
	finished time.Time,
) successfulRunTransition {
	fields := store.RunFields{FinishedAt: store.WriteTime(finished), ResultRef: run.ResultRef}
	if run.ResultRef == nil && len(result) > 0 {
		fields.Result = store.WriteValue(result)
	}
	e.addExecutionTrace(&fields, domain.RunStateCompleted, execTrace)

	var execDur time.Duration
	var started bool
	if run.StartedAt != nil {
		started = true
		execDur = finished.Sub(*run.StartedAt)
	}

	return successfulRunTransition{
		to:       domain.RunStateCompleted,
		fields:   fields,
		finished: finished,
		execDur:  execDur,
		started:  started,
	}
}

// boostPriority adds boost to current priority, capping at 10 and
// guarding against integer overflow.
func boostPriority(current, boost int) int {
	boosted := current + boost
	if boosted < current { // integer overflow
		return 10
	}
	return min(boosted, 10)
}

// retryStatusFields carries the error of the spent attempt. A queued run has no
// failure reason: only a run that ends failed or dead_letter records one.
func retryStatusFields(run *domain.JobRun, job *domain.Job, errMsg string, failedAt time.Time) map[string]any {
	fields := map[string]any{
		fieldAttempt:       run.Attempt + 1,
		fieldError:         domain.StorableText(errMsg),
		fieldStartedAt:     nil,
		fieldFinishedAt:    nil,
		fieldRetryingSince: run.FirstFailureStart(run.DatabaseTime(failedAt)),
	}
	if job.RetryPriorityBoost > 0 {
		fields["priority"] = boostPriority(run.Priority, job.RetryPriorityBoost)
	}
	return fields
}

func terminalStatusFields(finishedAt time.Time, errMsg string, reason domain.FailureReason) store.RunFields {
	return store.RunFields{
		FinishedAt:    store.WriteTime(finishedAt),
		Error:         store.WriteValue(domain.StorableText(errMsg)),
		FailureReason: reason,
	}
}

// applyTerminalRunFields updates run in memory from the fields its terminal
// move carries, once that move has committed, so every post-run consumer sees
// the outcome that was stored instead of the stale running snapshot.
func applyTerminalRunFields(run *domain.JobRun, status domain.RunStateName, fields *store.RunFields) {
	run.Status = status
	if result, ok := fields.Result.Get(); ok {
		run.Result = result
	}
	if errMsg, ok := fields.Error.Get(); ok {
		run.Error = errMsg
	}
	run.FailureReason = fields.FailureReason
	if finishedAt, _ := fields.FinishedAt.Get(); finishedAt != nil {
		run.FinishedAt = new(*finishedAt)
	}
}

type timeoutRunTransition struct {
	retry   bool
	retryAt time.Time
	errMsg  string
	// requeue is what a retry writes and fields what the end of the run writes: one of the two is used.
	requeue map[string]any
	fields  store.RunFields
}

func newTimeoutRunTransition(run *domain.JobRun, job *domain.Job, policy executionPolicy, finishedAt time.Time) timeoutRunTransition {
	next := policy.nextAttempt(run, domain.FailureReasonNone, 0, finishedAt)
	if next.Retry() {
		return timeoutRunTransition{
			retry:   true,
			retryAt: finishedAt.Add(next.Wait),
			errMsg:  executionTimedOutError,
			requeue: retryStatusFields(run, job, executionTimedOutError, finishedAt),
		}
	}
	errMsg := executionTimedOutError
	if next.Stop == domain.RetryStopTime {
		errMsg = policy.retry.TimeUpError(errMsg)
	}
	return timeoutRunTransition{
		errMsg: errMsg,
		fields: terminalStatusFields(finishedAt, errMsg, domain.FailureReasonJobError),
	}
}

type systemFailureTransition struct {
	from     domain.RunStateName
	to       domain.RunStateName
	fields   store.RunFields
	finished time.Time
}

func newSystemFailureTransition(run *domain.JobRun, reason string, finished time.Time) systemFailureTransition {
	return systemFailureTransition{
		from:     run.Status,
		to:       domain.RunStateDeadLetter,
		fields:   terminalStatusFields(finished, reason, domain.FailureReasonSystemError),
		finished: finished,
	}
}
