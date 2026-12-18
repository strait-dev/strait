package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

// The replay of a dead letter of a code-first workflow run (P5-D9). It makes a new run with the same input on the
// current version of the workflow, linked back by replay_of_run_id; the old run never changes. A repeat of the
// request answers with the run the first one made, so a lost answer is safe to send again.

const workflowReplayPath = "/v1/workflows/runs/{runID}/replay"

// WorkflowReplayer replays dead letters of workflow runs.
type WorkflowReplayer interface {
	Replay(ctx context.Context, scope store.TenantScope, runID string, admit store.WorkflowRunAdmit) (store.WorkflowReplay, error)
}

// SetWorkflowReplays serves the replay of dead workflow runs. It is called before the server serves; without it
// that route answers 503. A setter, like SetWorkflowStepRoutes, keeps ServerDeps small enough to pass by value.
func (s *Server) SetWorkflowReplays(replays WorkflowReplayer) { s.workflowReplays = replays }

// WorkflowReplayInput names the dead letter to replay.
type WorkflowReplayInput struct {
	RunID string `path:"runID" doc:"The dead letter to replay: its public id, such as run_01h455vb4pex5vsknk084sn02q, or its UUID"`
}

// WorkflowReplayBody is the run that replays the dead letter.
type WorkflowReplayBody struct {
	RunID       string `json:"run_id" doc:"The new run"`
	ReplayOfRun string `json:"replay_of_run_id" doc:"The dead letter it replays"`
	Created     bool   `json:"created" doc:"False when an earlier request made the run"`
}

// WorkflowReplayOutput is the answer of a replay.
type WorkflowReplayOutput struct {
	Body WorkflowReplayBody
}

// mountWorkflowReplayRoutes adds the replay route of workflow runs under /v1. A replay starts a run, so it needs
// the right to trigger workflows.
func (s *Server) mountWorkflowReplayRoutes(r chi.Router) {
	r.With(s.requirePermission(domain.ScopeWorkflowsTrigger)).Post(
		"/workflows/runs/{runID}/replay", TypedHandler(s, http.StatusOK, s.handleReplayWorkflowRun))
}

// registerWorkflowReplayOps documents the replay route of workflow runs.
func registerWorkflowReplayOps(api huma.API, s *Server) {
	RegisterTypedOp(api, OpMeta{
		ID: "replay-workflow-run", Method: http.MethodPost, Path: workflowReplayPath,
		Summary: "Replay a dead letter of a workflow run",
		Description: "Starts a new run of the workflow from the start, with the same input, on its current version, linked to the dead letter by replay_of_run_id. " +
			"The dead letter does not change. One run replays a dead letter: a repeat of the request answers with that run and created false. " +
			"The new run counts against the project's run quotas as a trigger does: a replay at a quota answers 429.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 429, 500, 503},
	}, s.handleReplayWorkflowRun)
}

func (s *Server) handleReplayWorkflowRun(ctx context.Context, input *WorkflowReplayInput) (*WorkflowReplayOutput, error) {
	if s.workflowReplays == nil {
		return nil, huma.Error503ServiceUnavailable("workflow runs are not replayed here")
	}
	id, err := workflowRunID(input.RunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	// Only a dead letter is replayed, so the run is asked about as one before anything is read of it.
	original := &domain.JobRun{ID: id.String(), ProjectID: projectIDFromContext(ctx), Status: domain.RunStateDeadLetter}
	if err := s.refuseHiddenRun(ctx, original); err != nil {
		return nil, err
	}
	replay, err := s.workflowReplays.Replay(ctx, scope, id.String(), s.admitWorkflowReplay())
	if errors.Is(err, runs.ErrLimitReached) || errors.Is(err, runs.ErrAdmissionBusy) {
		return nil, s.triggerLimitAPIError(err, "failed to replay workflow run")
	}
	if statusErr, ok := errors.AsType[huma.StatusError](err); ok {
		return nil, statusErr
	}
	if err != nil {
		return nil, workflowReplayError(err)
	}
	newID, err := publicWorkflowRunID(replay.RunID)
	if err != nil {
		return nil, internalError("failed to replay workflow run", err)
	}
	oldID, err := domain.EncodeID(domain.IDPrefixRun, id)
	if err != nil {
		return nil, internalError("failed to replay workflow run", err)
	}
	if replay.Created {
		s.emitAuditEvent(ctx, domain.AuditActionRunReplayedDeadletter, "run", replay.RunID, map[string]any{
			fieldOriginalRunID: id.String(),
			fieldJobID:         replay.WorkflowID,
			"kind":             string(domain.RunKindWorkflow),
		})
	}
	return &WorkflowReplayOutput{Body: WorkflowReplayBody{RunID: newID, ReplayOfRun: oldID, Created: replay.Created}}, nil
}

// workflowRunID reads a run id in the path: a public run id or a UUID.
func workflowRunID(raw string) (uuid.UUID, error) {
	if id, err := uuid.Parse(raw); err == nil && len(raw) == 36 {
		return id, nil
	}
	id, err := domain.ParseID(domain.IDPrefixRun, raw)
	if err != nil {
		return uuid.Nil, huma.Error400BadRequest("runID is not a run id")
	}
	return id, nil
}

func publicWorkflowRunID(runID string) (string, error) {
	id, err := uuid.Parse(runID)
	if err != nil {
		return "", err
	}
	return domain.EncodeID(domain.IDPrefixRun, id)
}

// workflowReplayError maps the failure of a replay to its answer. A run of another project, environment or kind
// is not found, so the answer does not tell them apart.
func workflowReplayError(err error) error {
	switch {
	case errors.Is(err, store.ErrRunNotFound), errors.Is(err, store.ErrProjectNotFound):
		return huma.Error404NotFound("run not found")
	case errors.Is(err, store.ErrWorkflowNotReplayable):
		return huma.Error409Conflict("the workflow is disabled, archived or has no current version")
	case errors.Is(err, store.ErrRunConflict):
		return huma.Error409Conflict("run is not in dead_letter state")
	}
	if apiErr := enqueueAPIError(err); apiErr != nil {
		return apiErr
	}
	return internalError("failed to replay workflow run", err)
}
