package worker

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"strait/internal/dispatch"
	"strait/internal/domain"
)

type failurePoisonPillDetection struct {
	hash      string
	count     int
	threshold int
}

type failureRunTransition struct {
	retry      bool
	retryAt    time.Time
	errMsg     string
	errClass   string
	fields     map[string]any
	poisonPill *failurePoisonPillDetection
}

func newFailureRunTransition(
	run *domain.JobRun,
	job *domain.Job,
	policy executionPolicy,
	err error,
	errMsg string,
	errClass string,
	finishedAt time.Time,
) failureRunTransition {
	shouldRetry := run.Attempt < policy.maxAttempts
	if shouldRetry && !shouldRetryForClass(errClass) {
		shouldRetry = false
	}

	var metadataModified bool
	var poisonPill *failurePoisonPillDetection
	if shouldRetry && job.PoisonPillThreshold != nil && *job.PoisonPillThreshold > 0 {
		hash := errorHashForError(err)
		prevHash := run.Metadata["_error_hash"]
		count := 1
		if prevHash == hash {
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
		metadataModified = true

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

	if shouldRetry {
		fields := retryStatusFields(run, job, errMsg, errClass)
		if metadataModified {
			fields["metadata"] = run.Metadata
		}
		return failureRunTransition{
			retry:    true,
			retryAt:  retryNoSoonerThanAsked(policy.nextRetryAt(run.Attempt), err, finishedAt, policy.retryMaxSecs),
			errMsg:   errMsg,
			errClass: errClass,
			fields:   fields,
		}
	}

	fields := terminalStatusFields(finishedAt, errMsg, errClass)
	if metadataModified {
		fields["metadata"] = run.Metadata
	}
	return failureRunTransition{
		errMsg:     errMsg,
		errClass:   errClass,
		fields:     fields,
		poisonPill: poisonPill,
	}
}

// defaultRetryAfterCap bounds a requested delay when the policy sets no maximum.
const defaultRetryAfterCap = time.Hour

// retryNoSoonerThanAsked holds a retry back by the Retry-After the target sent.
// The delay is a floor under the policy's own time, and the policy's maximum
// delay caps it so a target cannot park a run.
func retryNoSoonerThanAsked(at time.Time, err error, now time.Time, maxDelaySecs int) time.Time {
	var rejected *dispatch.TargetRejectedError
	if !errors.As(err, &rejected) || rejected.RetryAfter <= 0 {
		return at
	}
	limit := time.Duration(maxDelaySecs) * time.Second
	if limit <= 0 {
		limit = defaultRetryAfterCap
	}
	if floor := now.Add(min(rejected.RetryAfter, limit)); floor.After(at) {
		return floor
	}
	return at
}
