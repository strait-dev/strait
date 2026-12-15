package workflows

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"

	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// SaveStreamSteps saves the steps of a StepSave and returns the reply to send on the stream. The save is taken only
// from the worker that holds the assignment, with the claim of the call, inside the project and environment of
// the stream: the save statement checks all of them against the open attempt and the worker task it locks.
func (s *Saver) SaveStreamSteps(ctx context.Context, workerID, projectID, environmentID, runID string, msg *workerv1.StepSave) *workerv1.StepSaveReply {
	reply := &workerv1.StepSaveReply{RunId: msg.GetRunId(), AssignmentId: msg.GetAssignmentId(), SaveId: msg.GetSaveId()}
	if !isUUID(msg.GetAssignmentId()) || !isUUID(runID) || msg.GetClaimGeneration() < 1 {
		reply.Error = &workerv1.WorkflowError{Code: CodeBadRequest, Message: "a save names its run, assignment and claim"}
		return reply
	}
	req := saveRequestOf(msg)
	caller := Caller{
		RunID: runID, ProjectID: projectID, EnvironmentID: environmentID,
		Claim: msg.GetClaimGeneration(), WorkerID: workerID, AssignmentID: msg.GetAssignmentId(),
	}
	out, err := s.saveStream(ctx, caller, req)
	if err != nil {
		var refusal *ProtocolError
		if !errors.As(err, &refusal) {
			slog.ErrorContext(ctx, "workflow step save on a stream failed", "error", err)
			refusal = &ProtocolError{Code: CodeInternal, Message: "internal error"}
		}
		reply.Error = workflowErrorOf(refusal)
		return reply
	}
	reply.Seen = int32(min(out.Seen, maxInt32)) //nolint:gosec // bounded above
	reply.More, reply.Pause = out.More, out.Pause
	for i := range out.Saved {
		reply.Saved = append(reply.Saved, savedStepProto(&out.Saved[i]))
	}
	for i := range out.Resolved {
		reply.Resolved = append(reply.Resolved, journalStepProto(&out.Resolved[i]))
	}
	return reply
}

const maxInt32 = 1<<31 - 1

// cleanupRuns reads whether a run is a cleanup run. *store.Queries has it.
type cleanupRuns interface {
	IsWorkflowCleanupRun(ctx context.Context, scope store.TenantScope, runID string) (bool, error)
}

var _ cleanupRuns = (*store.Queries)(nil)

// saveStream saves the steps of a StepSave with the cleanup flag of its run. The call token of a cleanup run says it
// is one; a save on a stream has no token, so the flag comes from the run, which never stops or starts being a
// cleanup run, and is kept for the next saves of the run (specs/workflowcleanup, NoNewStep).
func (s *Saver) saveStream(ctx context.Context, caller Caller, req *SaveRequest) (*SaveReply, error) {
	runs, ok := s.db.(cleanupRuns)
	if !ok {
		return s.Save(ctx, caller, req)
	}
	cleanup, known := s.cleanups.get(caller.RunID)
	if !known {
		scope, err := store.NewProjectScope(caller.ProjectID)
		if err != nil {
			return nil, refuse(CodeBadRequest, "run_id", "the run is not of this project")
		}
		cleanup, err = runs.IsWorkflowCleanupRun(ctx, scope, caller.RunID)
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, refuse(CodeNotFound, "run_id", "run not found")
		}
		if err != nil {
			return nil, err
		}
		s.cleanups.put(caller.RunID, cleanup)
	}
	caller.Cleanup = cleanup
	return s.Save(ctx, caller, req)
}

func workflowErrorOf(e *ProtocolError) *workerv1.WorkflowError {
	return &workerv1.WorkflowError{Code: e.Code, Message: e.Message, Field: e.Field, RetryAfterMs: e.RetryAfterMs}
}

// saveRequestOf reads a StepSave as the save of the HTTP route, so both go through the same checks.
func saveRequestOf(msg *workerv1.StepSave) *SaveRequest {
	req := &SaveRequest{Seen: int(msg.GetSeen()), Steps: make([]StepWrite, 0, len(msg.GetSteps()))}
	if msg.Met != nil {
		met := int(msg.GetMet())
		req.Met = &met
	}
	for _, step := range msg.GetSteps() {
		write := StepWrite{
			Branch: step.GetBranch(), Name: step.GetName(), Counter: int(step.GetCounter()), Type: step.GetType(),
			State: step.GetState(), Attempt: int(step.GetAttempt()), TookMs: step.GetTookMs(),
			Result: rawJSON(step.GetResultJson()), Retry: rawJSON(step.GetRetryJson()), DecidedBy: step.GetDecidedBy(),
		}
		if ref := step.GetResultRef(); ref != nil {
			write.ResultRef = &domain.ValueRef{Key: ref.GetUri(), Size: ref.GetSizeBytes(), SHA256: hex.EncodeToString(ref.GetSha256())}
		}
		if e := step.GetError(); e != nil {
			write.Error = &StepError{
				Type: e.GetType(), Message: e.GetMessage(), RetryAfterMs: e.GetRetryAfterMs(),
				Data: rawJSON(e.GetDataJson()), Cut: e.GetCut(),
			}
			if e.Retry != nil {
				retry := e.GetRetry()
				write.Error.Retry = &retry
			}
		}
		if step.GetWait() != nil || len(step.GetBranches()) > 0 {
			// Waits are not saved yet, and checkSave refuses their types; a marker keeps a wait on a type
			// that may be saved from passing as a plain step.
			write.Wait = json.RawMessage(`{}`)
		}
		req.Steps = append(req.Steps, write)
	}
	return req
}

func rawJSON(b []byte) json.RawMessage {
	if len(b) == 0 {
		return nil
	}
	return json.RawMessage(b)
}

func valueRefProto(ref *domain.ValueRef) *workerv1.ValueRef {
	if ref == nil {
		return nil
	}
	sum, _ := hex.DecodeString(ref.SHA256)
	return &workerv1.ValueRef{Uri: ref.Key, SizeBytes: ref.Size, Sha256: sum}
}

func stepErrorProto(e *StepError) *workerv1.StepError {
	if e == nil {
		return nil
	}
	return &workerv1.StepError{
		Type: e.Type, Message: e.Message, Retry: e.Retry, RetryAfterMs: e.RetryAfterMs, DataJson: e.Data,
		Reason: e.Reason, Cut: e.Cut,
	}
}

func childProto(c *ChildRun) *workerv1.ChildRun {
	if c == nil {
		return nil
	}
	return &workerv1.ChildRun{RunId: c.RunID, State: c.State}
}

func savedStepProto(step *SavedStep) *workerv1.SavedStep {
	out := &workerv1.SavedStep{
		Fresh: step.Fresh, State: step.State, Attempt: int32(min(step.Attempt, maxInt32)), //nolint:gosec // bounded above
		ResultJson: step.Result, ResultRef: valueRefProto(step.ResultRef), Error: stepErrorProto(step.Error),
		DecidedBy: step.DecidedBy, TimedOut: step.TimedOut, Child: childProto(step.Child),
	}
	if step.RetryInMs != nil {
		out.RetryInMs = *step.RetryInMs
	}
	return out
}

func journalStepProto(step *JournalStep) *workerv1.JournalStep {
	out := &workerv1.JournalStep{
		Branch: step.Branch, Name: step.Name, Counter: int32(min(step.Counter, maxInt32)), Type: step.Type, //nolint:gosec // bounded above
		State: step.State, Attempt: int32(min(step.Attempt, maxInt32)), ResultJson: step.Result, //nolint:gosec // bounded above
		ResultRef: valueRefProto(step.ResultRef), Error: stepErrorProto(step.Error),
		Order: int32(min(step.Order, maxInt32)), DecidedBy: step.DecidedBy, TimedOut: step.TimedOut, //nolint:gosec // bounded above
		Child: childProto(step.Child),
	}
	if step.RetryInMs != nil {
		out.RetryInMs = *step.RetryInMs
	}
	return out
}

func isUUID(s string) bool { return uuid.Validate(s) == nil }
