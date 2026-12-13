package workers

import (
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// endedStatus returns the status a call is stored with. A worker that says of a failed call that a
// retry cannot help gets a permanent failure, and the reason has no effect on any other status.
//
// It runs before the checks of the output, which can make a success a failure: that failure is the
// server's, and the worker's reason does not belong to it.
func endedStatus(status string, reason workerv1.FailureReason) string {
	if protocol.ResultFailureReason(status, reason) == domain.FailureReasonNonRetryable {
		return workertask.StatusRefused
	}
	return status
}

// unstorableStatus returns the status of a result whose values the database refuses. Only its text is
// lost: a permanent failure stays one, and so does an abandoned call, which counts differently from a
// failed one.
func unstorableStatus(status string) string {
	switch status {
	case workertask.StatusAbandoned, workertask.StatusRefused:
		return status
	default:
		return wordFailed
	}
}
