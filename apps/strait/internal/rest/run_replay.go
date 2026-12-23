package rest

import (
	"context"
	"errors"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/runs"
)

// ReplayRunRequest is where a replay starts.
type ReplayRunRequest struct {
	From string `json:"from" enum:"start,unfinished,step" doc:"start runs everything again. unfinished keeps the results of the steps that completed, and step also runs the step named in step, and all that follow it, again. Only a pipeline run has the last two."`
	Step string `json:"step,omitempty" doc:"The step_ref to start from. Only with from step."`
	// Pointers, so that a zero is refused and not read as absent.
	FromCheckpoint *int `json:"from_checkpoint,omitempty" minimum:"1" doc:"The sequence number of a checkpoint of the run. Its state is the payload of the new run, which runs in debug mode. Only for a run of a job."`
	Version        *int `json:"version,omitempty" minimum:"1" doc:"The version of the job to run, that of the run or a newer one. The same version as the run had when absent. Only for a run of a job."`
}

// request is the replay as the runs module takes it.
func (r ReplayRunRequest) request(ctx context.Context, route string) (runs.ReplayRequest, error) {
	if (r.FromCheckpoint != nil && *r.FromCheckpoint < 1) || (r.Version != nil && *r.Version < 1) {
		return runs.ReplayRequest{}, huma.Error400BadRequest("from_checkpoint and version must be positive integers")
	}
	req := runs.ReplayRequest{
		CreatedBy: actorFromContext(ctx), Metadata: sentryRunMetadata(ctx, route, nil),
		From: runs.ReplayFrom(r.From), Step: r.Step,
	}
	if r.FromCheckpoint != nil {
		req.Checkpoint = *r.FromCheckpoint
	}
	if r.Version != nil {
		req.Version = *r.Version
	}
	if err := req.Validate(); err != nil {
		return runs.ReplayRequest{}, huma.Error400BadRequest(err.Error())
	}
	return req, nil
}

type ReplayRunInput struct {
	RunID string `path:"run_id"`
	Body  ReplayRunRequest
}

type ReplayRunOutput struct {
	Body *Run
}

func (s *Server) handleReplayRun(ctx context.Context, input *ReplayRunInput) (*ReplayRunOutput, error) {
	original, err := s.runToReplay(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	if s.runControls == nil {
		return nil, errRunControlsMissing
	}
	req, err := input.Body.request(ctx, "POST /v2/runs/{run_id}/replay")
	if err != nil {
		return nil, err
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	made, err := s.runControls.Replay(ctx, scope, original.ID, req)
	if err != nil {
		return nil, s.runControlError(ctx, err, original.ID, "failed to replay run")
	}
	s.auditReplay(ctx, made, req)

	answer, err := s.runAgain(ctx, made.RunID)
	if err != nil {
		return nil, err
	}
	return &ReplayRunOutput{Body: answer}, nil
}

// NeedsReplay is runs:write, or the permission to start what the run executes, or for a dead letter the permission to
// replay it. Which one counts shows only when the run is read. The guard checks it as the handler does, because a
// repeat with an idempotency key gets the stored answer, which holds the run, and never reaches the handler.
var NeedsReplay = Permission{
	any: true, scopes: replayPermissions,
	guard: func(s *Server) func(http.Handler) http.Handler {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if _, err := s.runToReplay(r.Context(), chi.URLParam(r, pathParamRunID)); err != nil {
					writeTypedError(w, r, err)
					return
				}
				next.ServeHTTP(w, r)
			})
		}
	},
}

var replayPermissions = []string{
	domain.PermissionRunsWrite, domain.PermissionDeadLettersReplay,
	domain.PermissionJobsTrigger, domain.PermissionPipelinesTrigger, domain.PermissionWorkflowsTrigger,
}

// runToReplay returns the run of the path to a caller that may replay it. One that holds none of the permissions is
// refused before anything is read, so the answer does not tell it whether the run exists. The roles are read past the
// cache: a replay starts the code of the customer.
func (s *Server) runToReplay(ctx context.Context, runID string) (*domain.Run, error) {
	holds := func(permission string) (bool, error) {
		err := s.authorizeContext(ctx, requestPermissions{s: s, fresh: true}, permission, access.Resource{Type: resourceRun, ID: runID})
		if errors.Is(err, access.ErrUnavailable) {
			return false, accessError(err)
		}
		return err == nil, nil
	}
	held := make(map[string]bool, len(replayPermissions))
	var holdsAny bool
	for _, permission := range replayPermissions {
		ok, err := holds(permission)
		if err != nil {
			return nil, err
		}
		held[permission] = ok
		holdsAny = holdsAny || ok
	}
	if !holdsAny {
		return nil, huma.Error403Forbidden("insufficient permissions: a replay needs " + domain.PermissionRunsWrite + " or the permission to start what the run executes")
	}
	run, err := s.ownedRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	if held[domain.PermissionRunsWrite] || held[triggerPermissions[run.Kind]] || (run.Status.IsDeadLetter() && held[domain.PermissionDeadLettersReplay]) {
		return run, nil
	}
	return nil, huma.Error403Forbidden("insufficient permissions: requires " + domain.PermissionRunsWrite + " or " + triggerPermissions[run.Kind])
}

// auditReplay records one replay on the new run.
func (s *Server) auditReplay(ctx context.Context, made runs.Replay, req runs.ReplayRequest) {
	audit := runAuditOf(made.Kind)
	details := map[string]any{
		fieldOriginalRunID: made.OriginalID,
		audit.targetField:  made.TargetID,
		fieldFrom:          string(req.From),
	}
	action := domain.AuditActionRunReplayed
	switch {
	case made.Kind == domain.RunKindPipeline && req.From == runs.ReplayFromStep:
		action = domain.AuditActionPipelineRunSubtreeReplayed
		details["from_step_ref"] = req.Step
	case made.Kind == domain.RunKindPipeline:
		action = domain.AuditActionPipelineRunRetried
	case made.From.IsDeadLetter():
		action = domain.AuditActionRunReplayedDeadletter
	}
	if req.Checkpoint > 0 {
		details["from_checkpoint"], details["debug_mode"] = req.Checkpoint, true
	}
	s.emitAuditEvent(ctx, action, audit.resource, made.RunID, details)
}
