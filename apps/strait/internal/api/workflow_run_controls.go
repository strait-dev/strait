package api

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflows"
)

// Pause, resume and cancel of code-first workflow runs. They are not the routes of /v1/runs: a pause of a running
// workflow run is a request that its call honors after the step in flight is saved (P5-D8), and a cancel creates the
// cleanup run of the step.defer the run registered.

const workflowRunControlPath = "/workflow-runs/{runID}"

// workflowRunQueuedAnnouncer gives what sends the ready events of runs a transaction queued. The PgQue queue has it.
type workflowRunQueuedAnnouncer interface {
	WorkflowQueued() store.WorkflowQueuedAnnouncer
}

// workflowCleanupParents finds the parent of a cleanup run.
type workflowCleanupParents interface {
	GetWorkflowCleanupParent(ctx context.Context, scope store.TenantScope, runID string) (store.WorkflowCleanupParent, error)
}

// WorkflowRunControlInput names the workflow run to pause or resume.
type WorkflowRunControlInput struct {
	RunID string `path:"runID"`
}

// CancelWorkflowRunInput names the workflow run to cancel.
type CancelWorkflowRunInput struct {
	RunID string `path:"runID"`
	// A pointer so the schema marks the body optional.
	Body *CancelRunRequest
}

// WorkflowRunControlBody is the run after a pause, resume or cancel.
type WorkflowRunControlBody struct {
	Run *domain.JobRun `json:"run"`
	// PauseRequested says the run is running and is paused when its call ends, after the step in flight is saved.
	PauseRequested bool `json:"pause_requested" doc:"The run is running and is paused when its call ends, after the step in flight is saved."`
	// ChildrenCanceled is the number of runs below it that a cancel ended.
	ChildrenCanceled int64 `json:"children_canceled,omitempty" doc:"The number of runs below the run that the cancel ended."`
}

// WorkflowRunControlOutput is the answer of a pause, resume or cancel.
type WorkflowRunControlOutput struct {
	Body WorkflowRunControlBody
}

// mountWorkflowRunControlRoutes adds the routes under /v1.
func (s *Server) mountWorkflowRunControlRoutes(r chi.Router) {
	r.Route(workflowRunControlPath, func(r chi.Router) {
		r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/pause", TypedHandler(s, http.StatusOK, s.handlePauseWorkflowRun))
		r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/resume", TypedHandler(s, http.StatusOK, s.handleResumeWorkflowRun))
		r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/cancel", TypedHandler(s, http.StatusOK, s.handleCancelWorkflowRun))
	})
}

func registerWorkflowRunControlOps(api huma.API, s *Server) {
	const path = "/v1" + workflowRunControlPath
	RegisterTypedOp(api, OpMeta{
		ID: "pause-workflow-run", Method: http.MethodPost, Path: path + "/pause",
		Summary: "Pause a workflow run",
		Description: "Pauses a code-first workflow run. A queued or waiting run is paused at once. A running run keeps " +
			"running until its call ends, so the step in flight is saved, and is then paused; pause_requested says so.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{401, 403, 404, 409, 500, 503},
	}, s.handlePauseWorkflowRun)
	RegisterTypedOp(api, OpMeta{
		ID: "resume-workflow-run", Method: http.MethodPost, Path: path + "/resume",
		Summary: "Resume a workflow run",
		Description: "Resumes a paused code-first workflow run: back to its wait when no wait resolved meanwhile, else to " +
			"the queue. A running run with a pause asked for keeps running.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{401, 403, 404, 409, 500, 503},
	}, s.handleResumeWorkflowRun)
	RegisterTypedOp(api, OpMeta{
		ID: "cancel-workflow-run", Method: http.MethodPost, Path: path + "/cancel",
		Summary: "Cancel a workflow run",
		Description: "Cancels a code-first workflow run at once, and the runs it started. A call under way is refused at its " +
			"next save. Registered cleanups run after, in a cleanup run of their own.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500, 503},
	}, s.handleCancelWorkflowRun)
}

// workflowControls returns the controls over the server's store, or nil when the store has none.
func (s *Server) workflowControls() *workflows.Controls {
	db, ok := s.store.(workflows.ControlStore)
	if !ok {
		return nil
	}
	var announce store.WorkflowQueuedAnnouncer
	if queue, ok := s.queue.(workflowRunQueuedAnnouncer); ok {
		announce = queue.WorkflowQueued()
	}
	return workflows.NewControls(db, announce)
}

func (s *Server) handlePauseWorkflowRun(ctx context.Context, input *WorkflowRunControlInput) (*WorkflowRunControlOutput, error) {
	return s.controlWorkflowRun(ctx, input.RunID, runOperationPause, domain.AuditActionRunPaused,
		func(c *workflows.Controls, scope store.TenantScope) (store.WorkflowRunControl, error) {
			return c.Pause(ctx, scope, input.RunID)
		})
}

func (s *Server) handleResumeWorkflowRun(ctx context.Context, input *WorkflowRunControlInput) (*WorkflowRunControlOutput, error) {
	return s.controlWorkflowRun(ctx, input.RunID, runOperationResume, domain.AuditActionRunResumed,
		func(c *workflows.Controls, scope store.TenantScope) (store.WorkflowRunControl, error) {
			return c.Resume(ctx, scope, input.RunID)
		})
}

func (s *Server) handleCancelWorkflowRun(ctx context.Context, input *CancelWorkflowRunInput) (*WorkflowRunControlOutput, error) {
	var given string
	if input.Body != nil {
		given = input.Body.Reason
	}
	if utf8.RuneCountInString(given) > maxCancelReasonLen {
		return nil, huma.Error400BadRequest(fmt.Sprintf("reason must be %d characters or fewer", maxCancelReasonLen))
	}
	reason := cmp.Or(strings.TrimSpace(given), defaultCancelReason)
	return s.controlWorkflowRun(ctx, input.RunID, runOperationCancel, domain.AuditActionRunCancelled,
		func(c *workflows.Controls, scope store.TenantScope) (store.WorkflowRunControl, error) {
			return c.Cancel(ctx, scope, input.RunID, reason)
		})
}

// controlWorkflowRun does one control on a run of the caller's project and environment. A run of another project,
// or one that is not a workflow run, is not found, and nothing changes (WFL-105).
func (s *Server) controlWorkflowRun(ctx context.Context, runID, operation, action string,
	do func(*workflows.Controls, store.TenantScope) (store.WorkflowRunControl, error),
) (*WorkflowRunControlOutput, error) {
	controls := s.workflowControls()
	if controls == nil {
		return nil, huma.Error503ServiceUnavailable("workflow runs are not served here")
	}
	scope, err := requestScopeIn(ctx, projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	control, err := do(controls, scope)
	switch {
	case errors.Is(err, store.ErrRunNotFound):
		return nil, huma.Error404NotFound("run not found")
	case errors.Is(err, store.ErrWorkflowRunFinal) && control.From.IsDeadLetter():
		ended := &domain.JobRun{ID: runID, ProjectID: projectIDFromContext(ctx), Status: control.From}
		if err := s.refuseHiddenRun(ctx, ended); err != nil {
			return nil, err
		}
		return nil, invalidRunState(control.From, operation)
	case errors.Is(err, store.ErrWorkflowRunFinal), errors.Is(err, store.ErrWorkflowRunNotPaused):
		return nil, invalidRunState(control.From, operation)
	case err != nil:
		if refused := admissionAPIError(err); refused != nil {
			return nil, refused
		}
		return nil, internalError("failed to "+operation+" workflow run", err)
	}
	run, err := s.tenantRun(ctx, runID)
	if err != nil {
		return nil, internalError("failed to get updated run", err)
	}
	if control.Changed {
		s.emitAuditEvent(ctx, action, "run", runID, map[string]any{
			fieldPreviousStatus: string(control.From),
			"state":             string(control.To),
			"pause_requested":   control.PauseRequested,
			"children_canceled": control.Children,
		})
	}
	return &WorkflowRunControlOutput{Body: WorkflowRunControlBody{
		Run: run, PauseRequested: control.PauseRequested, ChildrenCanceled: control.Children,
	}}, nil
}

// cleanupValueReader returns the parent of a cleanup run as the reader of its values. A cleanup run reads the values
// of the run whose cleanups it carries out, of that run only, in its own project and environment.
func (s *Server) cleanupValueReader(ctx context.Context, reader store.ValueOwner) (store.ValueOwner, bool) {
	parents, ok := s.store.(workflowCleanupParents)
	if !ok || reader.Kind != store.ValueOwnerRun {
		return store.ValueOwner{}, false
	}
	scope, err := requestScopeIn(ctx, reader.ProjectID)
	if err != nil {
		return store.ValueOwner{}, false
	}
	parent, err := parents.GetWorkflowCleanupParent(ctx, scope, reader.ID)
	if err != nil {
		return store.ValueOwner{}, false
	}
	return store.RunValueOwner(reader.ProjectID, parent.RunID), true
}
