package protocol

import (
	"google.golang.org/protobuf/proto"

	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// FieldError means a message broke a rule of the protocol. It names the field and the rule, never
// the value: a message can hold tokens, and errors reach logs and the other side of the stream.
type FieldError struct {
	Field  string
	Reason string
}

func (e *FieldError) Error() string { return e.Field + " " + e.Reason }

// The status a result carries.
const (
	ResultSuccess = "success"
	ResultFailed  = "failed"
)

// CheckCredits refuses a credit total a worker may not state. Zero is fine: it pauses the worker.
func CheckCredits(credits *workerv1.Credits) error {
	if total := credits.GetTotal(); total < 0 || total > MaxCredits {
		return &FieldError{Field: "credits.total", Reason: "is out of range"}
	}
	return nil
}

// ResultFailureReason returns why a call with this status failed, or none when it did not fail. A
// worker may say only that the job failed or that a retry cannot help; every other reason is the
// server's to give. A value this server does not know counts as no reason, which is a job error.
func ResultFailureReason(status string, reason workerv1.FailureReason) domain.FailureReason {
	switch {
	case status != ResultFailed:
		return domain.FailureReasonNone
	case reason == workerv1.FailureReason_FAILURE_REASON_NON_RETRYABLE:
		return domain.FailureReasonNonRetryable
	default:
		return domain.FailureReasonJobError
	}
}

// CheckSavedResults refuses saved step results that are too large together. The gateway calls it
// before it sends an assignment.
func CheckSavedResults(saved []*workerv1.SavedResult) error {
	size := 0
	for _, result := range saved {
		size += proto.Size(result)
	}
	if size > MaxSavedResultsBytes {
		return &FieldError{Field: "task_assignment.saved_results", Reason: "are too large together"}
	}
	return nil
}
