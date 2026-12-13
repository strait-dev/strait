package worker

// Keys of the run columns a transition writes and of the details the executor
// reports about a run.
const (
	fieldAttempt       = "attempt"
	fieldError         = "error"
	fieldExecutionMode = "execution_mode"
	fieldFailureReason = "failure_reason"
	fieldFinishedAt    = "finished_at"
	fieldMaxAttempts   = "max_attempts"
	fieldNextRetryAt   = "next_retry_at"
	fieldProjectID     = "project_id"
	fieldStartedAt     = "started_at"
)
