package worker

import "time"

// Keys of the run columns a transition writes and of the details the executor
// reports about a run.
const (
	fieldAttempt       = "attempt"
	fieldDeclaredError = "declared_error"
	fieldError         = "error"
	fieldExecutionMode = "execution_mode"
	fieldFailureReason = "failure_reason"
	fieldFinishedAt    = "finished_at"
	fieldMaxAttempts   = "max_attempts"
	fieldMetadata      = "metadata"
	fieldNextRetryAt   = "next_retry_at"
	fieldProjectID     = "project_id"
	fieldResultRef     = "result_ref"
	fieldRetryingSince = "retrying_since"
	fieldStartedAt     = "started_at"

	fieldNextRetryBeforeExpiry = "next_retry_before_expiry"
)

// uncalledRun is what the move of a claimed run that was not called writes, whether the run goes
// back to the queue or waits.
type uncalledRun struct {
	reason  string
	retryAt time.Time
	// metadata is merged into the run's. Nil leaves it as it is.
	metadata map[string]string
	// beforeExpiry wakes the run at its start deadline when that falls before retryAt, so that it
	// can expire.
	beforeExpiry bool
}

func (u uncalledRun) columns() map[string]any {
	columns := map[string]any{
		fieldError:       u.reason,
		fieldStartedAt:   nil,
		fieldFinishedAt:  nil,
		fieldNextRetryAt: &u.retryAt,
	}
	if u.metadata != nil {
		columns[fieldMetadata] = u.metadata
	}
	if u.beforeExpiry {
		columns[fieldNextRetryBeforeExpiry] = true
	}
	return columns
}
