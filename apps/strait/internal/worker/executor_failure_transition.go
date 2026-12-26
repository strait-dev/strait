package worker

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/store"
)

type failurePoisonPillDetection struct {
	hash      string
	count     int
	threshold int
}

type failureRunTransition struct {
	retry   bool
	retryAt time.Time
	errMsg  string
	reason  domain.FailureReason
	// requeue is what a retry writes and fields what the end of the run writes: one of the two is used.
	requeue    map[string]any
	fields     store.RunFields
	poisonPill *failurePoisonPillDetection
	// expected marks the end the customer's code declared as one that needs no retry and no
	// review: the run ends failed and not as a dead letter.
	expected bool
}

func newFailureRunTransition(
	run *domain.JobRun,
	job *domain.Job,
	policy executionPolicy,
	err error,
	errMsg string,
	reason domain.FailureReason,
	finishedAt time.Time,
) failureRunTransition {
	declared, _ := errors.AsType[*domain.DeclaredError](err)
	next := policy.nextAttempt(run, reason, askedRetryDelay(err, declared), finishedAt)
	shouldRetry := next.Retry()
	if next.Stop == domain.RetryStopTime {
		errMsg = policy.retry.TimeUpError(errMsg)
	}

	var poisonPill *failurePoisonPillDetection
	if shouldRetry && job.PoisonPillThreshold != nil && *job.PoisonPillThreshold > 0 {
		hash, count := recordErrorHash(run, err)

		threshold := *job.PoisonPillThreshold
		if count >= threshold {
			shouldRetry = false
			errMsg = fmt.Sprintf("poison pill detected (same error %d times): %s", count, errMsg)
			poisonPill = &failurePoisonPillDetection{
				hash:      hash,
				count:     count,
				threshold: threshold,
			}
		}
	}

	transition := failureRunTransition{
		retry:      shouldRetry,
		errMsg:     errMsg,
		reason:     reason,
		poisonPill: poisonPill,
		expected:   isExpectedEnd(declared),
	}
	if shouldRetry {
		transition.retryAt = finishedAt.Add(next.Wait)
		transition.requeue = retryStatusFields(run, job, errMsg, finishedAt)
		if job.PoisonPillThreshold != nil && *job.PoisonPillThreshold > 0 {
			// The count matters to the next attempt only. A final move writes no metadata.
			transition.requeue[fieldMetadata] = run.Metadata
		}
		if declared != nil {
			transition.requeue[fieldDeclaredError] = declared
		}
	} else {
		transition.fields = terminalStatusFields(finishedAt, errMsg, reason)
		transition.fields.DeclaredError = declared
	}
	return transition
}

// isExpectedEnd reports an error the customer's code declared as one that is not retried.
func isExpectedEnd(declared *domain.DeclaredError) bool {
	return declared != nil && !declared.Retries()
}

// askedRetryDelay is the delay before the next attempt that the target asked for, or zero.
func askedRetryDelay(err error, declared *domain.DeclaredError) time.Duration {
	if declared != nil && declared.RetryAfterMs > 0 {
		return declared.RetryAfter()
	}
	if rejected, ok := errors.AsType[*dispatch.TargetRejectedError](err); ok {
		return rejected.RetryAfter
	}
	return 0
}

// recordErrorHash notes the hash of the error in the run's metadata, with how many
// attempts in a row have failed with it.
func recordErrorHash(run *domain.JobRun, err error) (hash string, count int) {
	hash = errorHashForError(err)
	count = 1
	if run.Metadata["_error_hash"] == hash {
		if raw, ok := run.Metadata["_error_hash_count"]; ok {
			if n, parseErr := strconv.Atoi(raw); parseErr == nil {
				count = n + 1
			}
		}
	}
	if run.Metadata == nil {
		run.Metadata = make(map[string]string)
	}
	run.Metadata["_error_hash"] = hash
	run.Metadata["_error_hash_count"] = strconv.Itoa(count)
	return hash, count
}
