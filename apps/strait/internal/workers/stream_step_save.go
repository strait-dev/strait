package workers

import (
	"context"
	"log/slog"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// StepSaver saves the steps a worker sends with a StepSave. The workflows module implements it; the gateway only
// says who sent the save. projectID, environmentID and workerID come from the registration of the stream, never
// from the message, and runID is the internal id of the run the message names.
type StepSaver interface {
	SaveStreamSteps(ctx context.Context, workerID, projectID, environmentID, runID string, msg *workerv1.StepSave) *workerv1.StepSaveReply
}

// WithStepSaver lets the workers of this server save the steps of workflow calls on their streams.
func WithStepSaver(saver StepSaver) ServerOption {
	return func(s *Server) {
		s.stepSaver = saver
	}
}

// handleStepSave saves the steps of one StepSave and queues the reply on the stream. The save statement checks
// the assignment against worker_tasks of this worker and project, and the claim against the open attempt, so a
// save for a task of another worker or an old claim is refused there. A reply that does not fit in the send queue
// is dropped: the worker sends the same save again, and the journal answers with the rows it saved the first time.
func (s *workerService) handleStepSave(ctx context.Context, workerID, projectID string, msg *workerv1.StepSave) {
	if msg == nil {
		return
	}
	reply := &workerv1.StepSaveReply{RunId: msg.GetRunId(), AssignmentId: msg.GetAssignmentId(), SaveId: msg.GetSaveId()}
	environmentID, connected := s.registry.environmentOf(projectID, workerID)
	switch {
	case !connected:
		return
	case s.stepSaver == nil:
		reply.Error = &workerv1.WorkflowError{Code: "service_unavailable", Message: "this gateway does not save workflow steps"}
	case len(msg.GetRunId()) > maxRunIDLen:
		reply.Error = &workerv1.WorkflowError{Code: "bad_request", Field: "run_id", Message: "the run id is too long"}
	default:
		reply = s.stepSaver.SaveStreamSteps(ctx, workerID, projectID, environmentID, internalRunID(msg.GetRunId()), msg)
	}
	s.registry.tell(projectID, workerID, &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_StepSaveReply{StepSaveReply: reply}})
	if reply.GetError() != nil {
		slog.DebugContext(ctx, "grpc step save refused", fieldWorkerID, workerID, "code", reply.GetError().GetCode())
	}
}

// environmentOf returns the environment of a connected worker, empty for one that serves every environment of its
// project, and whether the worker is connected to this registry.
func (r *ConnectionRegistry) environmentOf(projectID, workerID string) (string, bool) {
	if r == nil {
		return "", false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	w, ok := r.workers[workerRegistryKey(projectID, workerID)]
	if !ok || w.endingLocked() {
		return "", false
	}
	return w.EnvironmentID, true
}
