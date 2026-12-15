package workers

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// refuseOutput returns why the server does not take the output of a call that succeeded, or nil. The
// same call would return the same output again, so a refused one ends the run for good, with the text
// of the refusal. message is the message or field that holds the output.
func refuseOutput(message string, r *workerv1.TaskResult) *workerv1.ErrorDetail {
	refusal := &workerv1.ErrorDetail{RunId: publicRunID(r.GetRunId()), AssignmentId: r.GetAssignmentId()}
	switch {
	case r.GetOutputRef() != nil && len(r.GetOutputJson()) > 0:
		refusal.Code = workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE
		refusal.Field = message + ".output_ref"
		refusal.Message = "the worker answered with both output_json and output_ref, and a result has at most one"
	case r.GetOutputRef() != nil:
		err := valueRefOf(r.GetOutputRef()).Check()
		if err == nil {
			return nil
		}
		refusal.Code = workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE
		refusal.Field = message + ".output_ref"
		refusal.Message = "the worker answered with an output_ref that cannot be used: " + err.Error()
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

// valueRefOf is a reference as the protocol carries it. Only the engine that ends the run says whether the
// value exists and is the run's own.
func valueRefOf(ref *workerv1.ValueRef) domain.ValueRef {
	return domain.ValueRef{Key: ref.GetUri(), Size: ref.GetSizeBytes(), SHA256: hex.EncodeToString(ref.GetSha256())}
}

// protocolRef is the inverse of valueRefOf.
func protocolRef(ref *domain.ValueRef) (*workerv1.ValueRef, error) {
	if ref == nil {
		return nil, nil //nolint:nilnil // most payloads are sent inline
	}
	sum, err := hex.DecodeString(ref.SHA256)
	if err != nil {
		return nil, fmt.Errorf("payload reference: %w", err)
	}
	return &workerv1.ValueRef{Uri: ref.Key, SizeBytes: ref.Size, Sha256: sum}, nil
}

// referOutput gives a success that answers with a reference the status and the stored form of it. It runs
// after refuseResultOutput, so the reference is well formed.
func referOutput(tr *workerv1.TaskResult) {
	ref := tr.GetOutputRef()
	if ref == nil || !taskResultStatusRequiresJSONOutput(tr.GetStatus()) {
		return
	}
	encoded, err := json.Marshal(valueRefOf(ref))
	if err != nil {
		tr.Status, tr.ErrorMessage, tr.OutputRef = wordFailed, invalidWorkerOutputError, nil
		return
	}
	tr.Status, tr.OutputJson, tr.OutputRef = workertask.StatusReference, encoded, nil
}

// refuseResultOutput makes a result whose output is refused a permanent failure, and returns the
// refusal for the worker. The output of a failed call is never read, so one that is too large is only
// dropped.
func refuseResultOutput(message string, tr *workerv1.TaskResult) *workerv1.ErrorDetail {
	refusal := refuseOutput(message, tr)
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
