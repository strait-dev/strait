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

// ResultFailureReason returns why a result failed, or none for a success. A worker may say only that
// the job failed or that a retry cannot help; every other reason is the server's to give.
func ResultFailureReason(result *workerv1.TaskResult) (domain.FailureReason, error) {
	reason := result.GetFailureReason()
	if result.GetStatus() == ResultSuccess {
		if reason != workerv1.FailureReason_FAILURE_REASON_UNSPECIFIED {
			return domain.FailureReasonNone, &FieldError{Field: "task_result.failure_reason", Reason: "is set on a success"}
		}
		return domain.FailureReasonNone, nil
	}
	if result.GetStatus() != ResultFailed {
		return domain.FailureReasonNone, &FieldError{Field: "task_result.status", Reason: "is not success or failed"}
	}
	switch reason {
	case workerv1.FailureReason_FAILURE_REASON_UNSPECIFIED, workerv1.FailureReason_FAILURE_REASON_JOB_ERROR:
		return domain.FailureReasonJobError, nil
	case workerv1.FailureReason_FAILURE_REASON_NON_RETRYABLE:
		return domain.FailureReasonNonRetryable, nil
	default:
		return domain.FailureReasonNone, &FieldError{Field: "task_result.failure_reason", Reason: "is not one a worker may send"}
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
