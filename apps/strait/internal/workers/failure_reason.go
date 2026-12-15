package workers

import (
	"encoding/json"
	"log/slog"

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

// declareError gives a failed result the status and the stored form of the error its handler declared. An
// error that cannot be read declares nothing, and the result stays what its failure reason makes it.
func declareError(tr *workerv1.TaskResult) {
	sent := tr.GetDeclaredError()
	if sent == nil {
		return
	}
	declared, err := domain.NewDeclaredError(domain.DeclaredError{
		Type: sent.GetType(), Message: sent.GetMessage(), Retry: sent.Retry,
		RetryAfterMs: sent.GetRetryAfterMs(), Data: sent.GetDataJson(),
	})
	if err != nil || declared == nil {
		slog.Warn("grpc task result: unreadable declared error", "run_id", tr.GetRunId(), fieldError, err)
		return
	}
	encoded, err := json.Marshal(declared)
	if err != nil {
		slog.Warn("grpc task result: declared error not encoded", "run_id", tr.GetRunId(), fieldError, err)
		return
	}
	tr.Status, tr.OutputJson = workertask.StatusDeclared, encoded
	tr.ErrorMessage = truncateWithMarker(declared.Error(), maxErrorMsgBytes)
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
