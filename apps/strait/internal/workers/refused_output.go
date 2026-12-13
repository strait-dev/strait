package workers

import (
	"fmt"
	"log/slog"

	"strait/internal/dispatch/workertask"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// reportedOutput is what a worker says a call returned, in a result or in its registration.
type reportedOutput interface {
	GetRunId() string
	GetAssignmentId() string
	GetOutputJson() []byte
	GetOutputRef() *workerv1.ValueRef
}

// refuseOutput returns why the server does not take the output of a call that succeeded, or nil. The
// same call would return the same output again, so a refused one ends the run for good, with the text
// of the refusal. message is the message or field that holds the output.
func refuseOutput(message string, r reportedOutput) *workerv1.ErrorDetail {
	refusal := &workerv1.ErrorDetail{RunId: publicRunID(r.GetRunId()), AssignmentId: r.GetAssignmentId()}
	switch {
	case r.GetOutputRef() != nil:
		refusal.Code = workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE
		refusal.Field = message + ".output_ref"
		refusal.Message = "the worker answered with output_ref, and output references are not supported yet"
	case len(r.GetOutputJson()) > protocol.MaxInlineOutputBytes:
		refusal.Code = workerv1.ErrorCode_ERROR_CODE_OUTPUT_TOO_LARGE
		refusal.Field = message + ".output_json"
		refusal.Message = fmt.Sprintf("the output has %d bytes and the largest a result carries is %d",
			len(r.GetOutputJson()), protocol.MaxInlineOutputBytes)
	default:
		return nil
	}
	return refusal
}

// refuseResultOutput makes a result whose output is refused a permanent failure, and returns the
// refusal for the worker. The output of a failed call is never read, so one that is too large is only
// dropped.
func refuseResultOutput(tr *workerv1.TaskResult) *workerv1.ErrorDetail {
	refusal := refuseOutput("task_result", tr)
	if refusal == nil {
		return nil
	}
	tr.OutputJson, tr.OutputRef = nil, nil
	if !taskResultStatusRequiresJSONOutput(tr.GetStatus()) {
		return nil
	}
	tr.Status, tr.ErrorMessage = workertask.StatusRefused, refusal.GetMessage()
	return refusal
}

// refuseReportedOutput is refuseResultOutput for a call the worker reports when it registers.
func refuseReportedOutput(t *workerv1.InFlightTask) *workerv1.ErrorDetail {
	refusal := refuseOutput("registration.in_flight_tasks", t)
	if refusal == nil {
		return nil
	}
	t.OutputJson, t.OutputRef = nil, nil
	if !taskResultStatusRequiresJSONOutput(t.GetStatus()) {
		return nil
	}
	t.Status, t.ErrorMessage = workertask.StatusRefused, refusal.GetMessage()
	return refusal
}

// tellRefusal tells the worker that its output was refused. The run holds the same text, so a worker
// that does not read its stream only misses the log line.
func (s *workerService) tellRefusal(projectID, workerID string, refusal *workerv1.ErrorDetail) {
	if refusal == nil {
		return
	}
	slog.Warn("grpc task result: output refused", fieldWorkerID, workerID,
		"run_id", internalRunID(refusal.GetRunId()), "code", refusal.GetCode().String(), fieldError, refusal.GetMessage())
	s.sendError(projectID, workerID, refusal)
}

// sendError tells the worker why something it sent was refused, on a stream that stays open.
func (s *workerService) sendError(projectID, workerID string, refusal *workerv1.ErrorDetail) {
	s.registry.tell(projectID, workerID, &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Error{Error: refusal}})
}
