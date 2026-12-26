package workers

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"strait/internal/groupcommit"
	"strait/internal/telemetry"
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
	ctx, span := s.startMessageSpan(ctx, workerMessageStepSave, projectID, workerID, msg.GetRunId())
	defer span.End()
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
		if code := reply.GetError().GetCode(); code == stepSaveCodeInternal {
			telemetry.FailSpanDefect(span, code)
		} else {
			telemetry.FailSpanExpected(span, code)
		}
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

const (
	// maxStreamStepSaves is how many saves of one stream are written at once: the saves one call may have
	// without an answer (protocol section 6, limits.json).
	maxStreamStepSaves = 8
	// maxNodeStepSaves bounds the saves of all the streams of this node being written at once. The saves wait
	// in the queue of the group commit of workflows, and only its leader holds a connection, so the bound is the
	// size of one statement: a lower one kept the saves of a node from ever filling a statement.
	maxNodeStepSaves = groupcommit.MaxBatch
	// stepSaveBusyRetryMs is the least time a worker waits before it sends a save again that found no room. Up to
	// as much again is added at random, so the refused saves of many streams do not come back together.
	stepSaveBusyRetryMs = 100
	// stepSaveCodeRateLimited is the code of a save that was not taken and has to be sent again, with the
	// same save_id (apps/strait/protocol/workflow/v1/errors.json).
	stepSaveCodeRateLimited = "rate_limited"
	// stepSaveCodeInternal is the code of a save that failed for a fault of the server.
	stepSaveCodeInternal = "internal_error"
	// stepSaveWaitLimit bounds how long the receive loop holds a result back for the saves of its run.
	stepSaveWaitLimit = 10 * time.Second
)

// beside starts a StepSave beside the receive loop and reports true; the loop reads on, because a save waits
// for row locks of its run.
func (s *workerService) beside(
	ctx context.Context, gate *streamHandlerGate, loops loopGroup, saves *streamSaves, streamErr chan<- error,
	workerID, projectID string, msg *workerv1.WorkerMessage,
) bool {
	if save := msg.GetStepSave(); save != nil {
		s.startStepSave(ctx, gate, loops, saves, streamErr, workerID, projectID, save)
		return true
	}
	return false
}

// startStepSave writes one StepSave beside the receive loop of its stream, so a save that waits for the
// locks of its run never stops the stream from reading heartbeats, log lines and results. A save that finds
// no room, on the stream or on the node, is answered rate_limited and nothing is written: the worker sends
// the same save again after retry_after_ms, and the journal answers a save that was taken once with the rows
// it saved. The disconnect cleanup of the stream waits for the saves that run, as for a result (gate).
func (s *workerService) startStepSave(
	ctx context.Context, gate *streamHandlerGate, loops loopGroup, saves *streamSaves, streamErr chan<- error,
	workerID, projectID string, msg *workerv1.StepSave,
) {
	end, ok := saves.begin(internalRunID(msg.GetRunId()))
	if !ok {
		s.refuseBusyStepSave(projectID, workerID, msg)
		return
	}
	if !s.takeStepSaveWrite() {
		end()
		s.refuseBusyStepSave(projectID, workerID, msg)
		return
	}
	if !gate.enter() {
		// The stream is ending; the worker sends the save again on its next stream.
		s.endStepSaveWrite()
		end()
		return
	}
	goStreamLoop(loops, loopStepSave, reportStreamEnd(streamErr), func() {
		defer end()
		defer s.endStepSaveWrite()
		defer gate.leave()
		s.handleStepSave(ctx, workerID, projectID, msg)
	})
}

// refuseBusyStepSave answers a save that was not taken.
func (s *workerService) refuseBusyStepSave(projectID, workerID string, msg *workerv1.StepSave) {
	s.registry.tell(projectID, workerID, &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_StepSaveReply{
		StepSaveReply: &workerv1.StepSaveReply{
			RunId: msg.GetRunId(), AssignmentId: msg.GetAssignmentId(), SaveId: msg.GetSaveId(),
			Error: &workerv1.WorkflowError{
				Code: stepSaveCodeRateLimited, Message: "too many saves are being written: send this one again",
				RetryAfterMs: stepSaveBusyRetryMs + rand.Int64N(stepSaveBusyRetryMs), //nolint:gosec // Spreads retries.
			},
		},
	}})
}

// takeStepSaveWrite takes one of the node's step save writes if one is free.
func (s *workerService) takeStepSaveWrite() bool {
	if s.stepSaveWrites == nil {
		return true
	}
	select {
	case s.stepSaveWrites <- struct{}{}:
		return true
	default:
		return false
	}
}

func (s *workerService) endStepSaveWrite() {
	if s.stepSaveWrites != nil {
		<-s.stepSaveWrites
	}
}

// streamSaves knows the saves of one stream that are being written, so that a result of the same run waits
// for them and the stream never writes more than maxStreamStepSaves at once.
type streamSaves struct {
	slots chan struct{}

	mu    sync.Mutex
	byRun map[string]*savingRun
}

// savingRun counts the saves of one run being written. done closes when the last one ends.
type savingRun struct {
	saves int
	done  chan struct{}
}

func newStreamSaves() *streamSaves {
	return &streamSaves{slots: make(chan struct{}, maxStreamStepSaves), byRun: make(map[string]*savingRun)}
}

// begin takes a slot of the stream for a save of the run, until the returned function is called. It reports
// false when every slot is taken.
func (q *streamSaves) begin(runID string) (end func(), ok bool) {
	select {
	case q.slots <- struct{}{}:
	default:
		return nil, false
	}
	q.mu.Lock()
	run := q.byRun[runID]
	if run == nil {
		run = &savingRun{done: make(chan struct{})}
		q.byRun[runID] = run
	}
	run.saves++
	q.mu.Unlock()
	return sync.OnceFunc(func() {
		q.mu.Lock()
		run.saves--
		if run.saves == 0 {
			delete(q.byRun, runID)
			close(run.done)
		}
		q.mu.Unlock()
		<-q.slots
	}), true
}

// wait returns once no save of the run is being written, or after stepSaveWaitLimit: the save statement
// fences the claim, so a result that overtakes a save loses nothing. A result waits here off the receive loop,
// parked in its own handler, so the loop reads the heartbeats and lines of the stream meanwhile.
func (q *streamSaves) wait(runID string) {
	q.mu.Lock()
	run := q.byRun[runID]
	q.mu.Unlock()
	if run == nil {
		return
	}
	timer := time.NewTimer(stepSaveWaitLimit)
	defer timer.Stop()
	select {
	case <-run.done:
	case <-timer.C:
	}
}
