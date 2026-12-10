package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"time"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
)

type approveWorkflowStepRequest struct {
	Approver string `json:"approver,omitempty"` // deprecated: ignored, approver is taken from auth context
}

type skipStepRequest struct {
	Reason string `json:"reason,omitempty"`
}

type forceCompleteStepRequest struct {
	Result json.RawMessage `json:"result,omitempty"`
}

type ListWorkflowRunsInput struct {
	WorkflowID string `path:"workflowID"`
	Limit      string `query:"limit"`
	Cursor     string `query:"cursor"`
}
type ListWorkflowRunsOutput struct{ Body PaginatedResponse }

func (s *Server) handleListWorkflowRuns(ctx context.Context, input *ListWorkflowRunsInput) (*ListWorkflowRunsOutput, error) {
	// Verify the parent workflow belongs to the caller's project.
	wf, err := s.tenantWorkflow(ctx, input.WorkflowID)
	if err != nil {
		return nil, lookupError(err, store.ErrWorkflowNotFound, "workflow not found", "failed to get workflow")
	}
	if err := requireProjectMatch(ctx, wf.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow not found")
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	runs, err := s.store.ListWorkflowRuns(ctx, input.WorkflowID, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list workflow runs", err)
	}

	return &ListWorkflowRunsOutput{Body: paginatedResult(runs, limit, func(run domain.WorkflowRun) string {
		return rowCursor(run.CreatedAt, run.ID)
	})}, nil
}

type ListWorkflowRunsByProjectInput struct {
	TagKey   string `query:"tag_key"`
	TagValue string `query:"tag_value"`
	Status   string `query:"status"`
	Limit    string `query:"limit"`
	Cursor   string `query:"cursor"`
}
type ListWorkflowRunsByProjectOutput struct{ Body PaginatedResponse }

func (s *Server) handleListWorkflowRunsByProject(ctx context.Context, input *ListWorkflowRunsByProjectInput) (*ListWorkflowRunsByProjectOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}

	if input.TagValue != "" && input.TagKey == "" {
		return nil, huma.Error400BadRequest("tag_key is required when tag_value is provided")
	}

	if input.TagKey != "" && input.Status != "" {
		return nil, huma.Error400BadRequest("status filter cannot be combined with tag_key; use one or the other")
	}

	var status *domain.WorkflowRunStatus
	if input.Status != "" {
		parsed := domain.WorkflowRunStatus(input.Status)
		if !parsed.IsValid() {
			return nil, huma.Error400BadRequest("status is invalid")
		}
		status = &parsed
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}

	var runs []domain.WorkflowRun
	if input.TagKey != "" {
		runs, err = s.store.ListWorkflowRunsByTagScoped(ctx, scope, input.TagKey, input.TagValue, limit+1, cursor)
	} else {
		runs, err = s.store.ListWorkflowRunsByProjectScoped(ctx, scope, status, limit+1, cursor)
	}
	if err != nil {
		return nil, internalError("failed to list workflow runs", err)
	}

	return &ListWorkflowRunsByProjectOutput{Body: paginatedResult(runs, limit, func(run domain.WorkflowRun) string {
		return rowCursor(run.CreatedAt, run.ID)
	})}, nil
}

type GetWorkflowRunInput struct {
	WorkflowRunID string `path:"workflowRunID"`
}
type GetWorkflowRunOutput struct{ Body *domain.WorkflowRun }

func (s *Server) handleGetWorkflowRun(ctx context.Context, input *GetWorkflowRunInput) (*GetWorkflowRunOutput, error) {
	run, err := s.getWorkflowRunWithStatusReadModel(ctx, input.WorkflowRunID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowRunNotFound) {
			return nil, huma.Error404NotFound("workflow run not found")
		}
		return nil, internalError("failed to get workflow run", err)
	}
	if err := requireProjectMatch(ctx, run.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run not found")
	}

	return &GetWorkflowRunOutput{Body: run}, nil
}

type CancelWorkflowRunInput struct {
	WorkflowRunID string `path:"workflowRunID"`
}
type CancelWorkflowRunOutput struct{ Body *domain.WorkflowRun }

func (s *Server) handleCancelWorkflowRun(ctx context.Context, input *CancelWorkflowRunInput) (*CancelWorkflowRunOutput, error) {
	run, err := s.tenantWorkflowRun(ctx, input.WorkflowRunID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowRunNotFound) {
			return nil, huma.Error404NotFound("workflow run not found")
		}
		return nil, internalError("failed to get workflow run", err)
	}
	if err := requireProjectMatch(ctx, run.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run not found")
	}
	if err := s.requireRunEnvironment(ctx, run); err != nil {
		return nil, err
	}

	if run.Status.IsTerminal() {
		return nil, huma.Error400BadRequest("workflow run already in terminal state")
	}

	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.store.UpdateWorkflowRunStatusScoped(ctx, scope, run.ID, run.Status, domain.WfStatusCanceled, map[string]any{
		"finished_at": time.Now(),
		"error":       "canceled by user",
	}); err != nil {
		return nil, huma.Error409Conflict("failed to cancel workflow run")
	}
	now := time.Now()
	reason := "workflow canceled by user"

	// Bulk-cancel all non-terminal step runs in one UPDATE.
	if _, err := s.store.CancelNonTerminalStepRunsScoped(ctx, scope, run.ID, now, reason); err != nil {
		return nil, internalError("failed to cancel workflow step runs", err)
	}

	// Bulk-cancel all non-terminal job runs linked to this workflow run.
	if _, err := s.store.CancelJobRunsByWorkflowRunScoped(ctx, scope, run.ID, now, reason); err != nil {
		return nil, internalError("failed to cancel workflow job runs", err)
	}

	// Cancel any pending event triggers for this workflow (non-fatal).
	if _, triggerErr := s.store.CancelEventTriggersByWorkflowRunScoped(ctx, scope, run.ID); triggerErr != nil {
		slog.Warn("failed to cancel event triggers for workflow (non-fatal)", "workflow_run_id", run.ID, "error", triggerErr)
	}

	updatedRun, err := s.tenantWorkflowRun(ctx, run.ID)
	if err != nil {
		return nil, internalError("failed to get updated workflow run", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionWorkflowRunCancelled, "workflow_run", run.ID, map[string]any{
		"workflow_id":     run.WorkflowID,
		"previous_status": string(run.Status),
	})

	return &CancelWorkflowRunOutput{Body: updatedRun}, nil
}

type PauseWorkflowRunInput struct {
	WorkflowRunID string `path:"workflowRunID"`
}
type PauseWorkflowRunOutput struct{ Body *domain.WorkflowRun }

func (s *Server) handlePauseWorkflowRun(ctx context.Context, input *PauseWorkflowRunInput) (*PauseWorkflowRunOutput, error) {
	run, err := s.tenantWorkflowRun(ctx, input.WorkflowRunID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowRunNotFound) {
			return nil, huma.Error404NotFound("workflow run not found")
		}
		return nil, internalError("failed to get workflow run", err)
	}
	if err := requireProjectMatch(ctx, run.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run not found")
	}
	if err := s.requireRunEnvironment(ctx, run); err != nil {
		return nil, err
	}
	if run.Status.IsTerminal() {
		return nil, huma.Error400BadRequest("workflow run already in terminal state")
	}
	if run.Status == domain.WfStatusPaused {
		return &PauseWorkflowRunOutput{Body: run}, nil
	}
	if run.Status != domain.WfStatusRunning {
		return nil, huma.Error400BadRequest("workflow run can only be paused from running state")
	}

	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.store.UpdateWorkflowRunStatusScoped(ctx, scope, run.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil); err != nil {
		return nil, huma.Error409Conflict("failed to pause workflow run")
	}

	// Mark affected job runs so resume knows to re-dispatch them (non-fatal).
	if _, markErr := s.store.MarkJobRunsPausedByWorkflowRun(ctx, run.ID); markErr != nil {
		slog.Warn("failed to mark job runs paused", "workflow_run_id", run.ID, "error", markErr)
	}

	updatedRun, err := s.tenantWorkflowRun(ctx, run.ID)
	if err != nil {
		return nil, internalError("failed to get updated workflow run", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionWorkflowRunPaused, "workflow_run", run.ID, map[string]any{
		"workflow_id": run.WorkflowID,
	})

	return &PauseWorkflowRunOutput{Body: updatedRun}, nil
}

type ResumeWorkflowRunInput struct {
	WorkflowRunID string `path:"workflowRunID"`
}
type ResumeWorkflowRunOutput struct{ Body *domain.WorkflowRun }

func (s *Server) handleResumeWorkflowRun(ctx context.Context, input *ResumeWorkflowRunInput) (*ResumeWorkflowRunOutput, error) {
	if s.workflowCallback == nil {
		return nil, huma.Error503ServiceUnavailable("workflow callback unavailable")
	}

	run, err := s.tenantWorkflowRun(ctx, input.WorkflowRunID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowRunNotFound) {
			return nil, huma.Error404NotFound("workflow run not found")
		}
		return nil, internalError("failed to get workflow run", err)
	}
	if err := requireProjectMatch(ctx, run.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run not found")
	}
	if err := s.requireRunEnvironment(ctx, run); err != nil {
		return nil, err
	}
	if run.Status != domain.WfStatusPaused {
		return nil, huma.Error400BadRequest("workflow run is not paused")
	}

	if err := s.workflowCallback.ResumeWorkflowRun(ctx, input.WorkflowRunID); err != nil {
		return nil, resumeError(err)
	}

	updatedRun, err := s.tenantWorkflowRun(ctx, run.ID)
	if err != nil {
		return nil, internalError("failed to get updated workflow run", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionWorkflowRunResumed, "workflow_run", run.ID, map[string]any{
		"workflow_id": run.WorkflowID,
	})

	return &ResumeWorkflowRunOutput{Body: updatedRun}, nil
}

type GetWorkflowRunLabelsInput struct {
	WorkflowRunID string `path:"workflowRunID"`
}
type GetWorkflowRunLabelsOutput struct{ Body any }

func (s *Server) handleGetWorkflowRunLabels(ctx context.Context, input *GetWorkflowRunLabelsInput) (*GetWorkflowRunLabelsOutput, error) {
	run, err := s.tenantWorkflowRun(ctx, input.WorkflowRunID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowRunNotFound) {
			return nil, huma.Error404NotFound("workflow run not found")
		}
		return nil, internalError("failed to get workflow run", err)
	}
	if err := requireProjectMatch(ctx, run.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run not found")
	}

	labels, err := s.store.ListWorkflowRunLabels(ctx, input.WorkflowRunID)
	if err != nil {
		return nil, internalError("failed to list workflow run labels", err)
	}
	return &GetWorkflowRunLabelsOutput{Body: map[string]any{"labels": labels}}, nil
}

type ListWorkflowStepRunsInput struct {
	WorkflowRunID string `path:"workflowRunID"`
	Limit         string `query:"limit"`
	Cursor        string `query:"cursor"`
}
type ListWorkflowStepRunsOutput struct{ Body PaginatedResponse }

func (s *Server) handleListWorkflowStepRuns(ctx context.Context, input *ListWorkflowStepRunsInput) (*ListWorkflowStepRunsOutput, error) {
	run, err := s.tenantWorkflowRun(ctx, input.WorkflowRunID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowRunNotFound) {
			return nil, huma.Error404NotFound("workflow run not found")
		}
		return nil, internalError("failed to get workflow run", err)
	}
	if err := requireProjectMatch(ctx, run.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run not found")
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	stepRuns, err := s.store.ListStepRunsByWorkflowRunScoped(ctx, scope, input.WorkflowRunID, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list workflow step runs", err)
	}

	return &ListWorkflowStepRunsOutput{Body: paginatedResult(stepRuns, limit, func(sr domain.WorkflowStepRun) string {
		return rowCursor(sr.CreatedAt, sr.ID)
	})}, nil
}

func (s *Server) loadScopedWorkflowRunForStepMutation(ctx context.Context, workflowRunID string) (*domain.WorkflowRun, error) {
	run, err := s.tenantWorkflowRun(ctx, workflowRunID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowRunNotFound) {
			return nil, huma.Error404NotFound("workflow run not found")
		}
		return nil, internalError("failed to get workflow run", err)
	}
	if run == nil {
		return nil, huma.Error404NotFound("workflow run not found")
	}
	if projectID := projectIDFromContext(ctx); projectID != "" && run.ProjectID != projectID {
		return nil, huma.Error404NotFound("workflow run not found")
	}
	if err := s.requireRunEnvironment(ctx, run); err != nil {
		return nil, err
	}
	return run, nil
}

type ApproveWorkflowStepInput struct {
	WorkflowRunID string                     `path:"workflowRunID"`
	StepRef       string                     `path:"stepRef"`
	Body          approveWorkflowStepRequest `json:"body"`
}
type ApproveWorkflowStepOutput struct{ Body any }

func (s *Server) handleApproveWorkflowStep(ctx context.Context, input *ApproveWorkflowStepInput) (*ApproveWorkflowStepOutput, error) {
	if s.workflowCallback == nil {
		return nil, huma.Error503ServiceUnavailable("workflow callback unavailable")
	}

	run, err := s.loadScopedWorkflowRunForStepMutation(ctx, input.WorkflowRunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}

	approver := actorFromContext(ctx)
	if approver == "" {
		return nil, huma.Error401Unauthorized("authenticated identity required")
	}

	if err := s.workflowCallback.ApproveStep(ctx, input.WorkflowRunID, input.StepRef, approver); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	stepRun, err := s.store.GetStepRunByWorkflowRunAndRefScoped(ctx, scope, input.WorkflowRunID, input.StepRef)
	if err != nil {
		return nil, internalError("failed to fetch workflow step run", err)
	}
	approval, err := s.store.GetWorkflowStepApprovalByStepRunID(ctx, stepRun.ID)
	if err != nil {
		return nil, internalError("failed to fetch workflow step approval", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowStepApproved, "workflow_step", stepRun.ID, map[string]any{
		"workflow_run_id": input.WorkflowRunID,
		"step_ref":        input.StepRef,
		"approver":        approver,
	})

	return &ApproveWorkflowStepOutput{Body: map[string]any{
		"step_run": stepRun,
		"approval": approval,
	}}, nil
}

type SkipWorkflowStepInput struct {
	WorkflowRunID string          `path:"workflowRunID"`
	StepRef       string          `path:"stepRef"`
	Body          skipStepRequest `json:"body"`
}
type SkipWorkflowStepOutput struct{ Body any }

func (s *Server) handleSkipWorkflowStep(ctx context.Context, input *SkipWorkflowStepInput) (*SkipWorkflowStepOutput, error) {
	if s.workflowCallback == nil {
		return nil, huma.Error503ServiceUnavailable("workflow callback unavailable")
	}

	run, err := s.loadScopedWorkflowRunForStepMutation(ctx, input.WorkflowRunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}

	if err := s.workflowCallback.SkipStep(ctx, input.WorkflowRunID, input.StepRef, input.Body.Reason, actorFromContext(ctx)); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	stepRun, err := s.store.GetStepRunByWorkflowRunAndRefScoped(ctx, scope, input.WorkflowRunID, input.StepRef)
	if err != nil {
		return nil, internalError("failed to fetch workflow step run", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowStepSkipped, "workflow_step", stepRun.ID, map[string]any{
		"workflow_run_id": input.WorkflowRunID,
		"step_ref":        input.StepRef,
		"reason":          input.Body.Reason,
	})

	return &SkipWorkflowStepOutput{Body: map[string]any{"step_run": stepRun}}, nil
}

type ForceCompleteWorkflowStepInput struct {
	WorkflowRunID string                   `path:"workflowRunID"`
	StepRef       string                   `path:"stepRef"`
	Body          forceCompleteStepRequest `json:"body"`
}
type ForceCompleteWorkflowStepOutput struct{ Body any }

func (s *Server) handleForceCompleteWorkflowStep(ctx context.Context, input *ForceCompleteWorkflowStepInput) (*ForceCompleteWorkflowStepOutput, error) {
	if s.workflowCallback == nil {
		return nil, huma.Error503ServiceUnavailable("workflow callback unavailable")
	}

	run, err := s.loadScopedWorkflowRunForStepMutation(ctx, input.WorkflowRunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}

	if err := s.workflowCallback.ForceCompleteStep(ctx, input.WorkflowRunID, input.StepRef, input.Body.Result); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	stepRun, err := s.store.GetStepRunByWorkflowRunAndRefScoped(ctx, scope, input.WorkflowRunID, input.StepRef)
	if err != nil {
		return nil, internalError("failed to fetch workflow step run", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowStepForceCompleted, "workflow_step", stepRun.ID, map[string]any{
		"workflow_run_id": input.WorkflowRunID,
		"step_ref":        input.StepRef,
	})

	return &ForceCompleteWorkflowStepOutput{Body: map[string]any{"step_run": stepRun}}, nil
}

type RetryWorkflowRunInput struct {
	WorkflowRunID string `path:"workflowRunID"`
}
type RetryWorkflowRunOutput struct{ Body *domain.WorkflowRun }

func (s *Server) handleRetryWorkflowRun(ctx context.Context, input *RetryWorkflowRunInput) (*RetryWorkflowRunOutput, error) {
	if s.workflowEngine == nil {
		return nil, huma.Error503ServiceUnavailable("workflow engine unavailable")
	}

	run, newRun, err := s.retryWorkflowRun(ctx, input.WorkflowRunID)
	if err != nil {
		return nil, err
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowRunRetried, "workflow_run", newRun.ID, map[string]any{
		"original_run_id": input.WorkflowRunID,
		"workflow_id":     run.WorkflowID,
	})

	return &RetryWorkflowRunOutput{Body: newRun}, nil
}

// retryWorkflowRun starts the retry of a workflow run the caller may retry. The
// single and the bulk route run it.
func (s *Server) retryWorkflowRun(ctx context.Context, workflowRunID string) (original, retry *domain.WorkflowRun, err error) {
	run, err := s.tenantWorkflowRun(ctx, workflowRunID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowRunNotFound) {
			return nil, nil, huma.Error404NotFound("workflow run not found")
		}
		return nil, nil, internalError("failed to get workflow run", err)
	}
	if err := requireProjectMatch(ctx, run.ProjectID); err != nil {
		return nil, nil, huma.Error404NotFound("workflow run not found")
	}
	if err := s.requireRunEnvironment(ctx, run); err != nil {
		return nil, nil, err
	}
	if !run.Status.IsTerminal() {
		return nil, nil, huma.Error400BadRequest("can only retry a workflow run in terminal state")
	}

	newRun, err := s.workflowEngine.RetryWorkflowRun(ctx, workflowRunID)
	switch {
	case errors.Is(err, domain.ErrWorkflowRunLimit):
		return nil, nil, huma.Error409Conflict("workflow is at max_concurrent_runs")
	case errors.Is(err, domain.ErrWorkflowDisabled):
		return nil, nil, huma.Error409Conflict("workflow is disabled")
	case err != nil:
		return nil, nil, internalError("failed to retry workflow run", err)
	}
	return run, newRun, nil
}

type workflowRunGraphNode struct {
	StepRef    string                  `json:"step_ref"`
	Type       domain.WorkflowStepType `json:"type"`
	Status     domain.StepRunStatus    `json:"status"`
	DependsOn  []string                `json:"depends_on,omitempty"`
	Attempt    int                     `json:"attempt"`
	StartedAt  *time.Time              `json:"started_at,omitempty"`
	FinishedAt *time.Time              `json:"finished_at,omitempty"`
	DurationMS int64                   `json:"duration_ms,omitempty"`
}

type GetWorkflowRunGraphInput struct {
	WorkflowRunID string `path:"workflowRunID"`
}
type GetWorkflowRunGraphOutput struct{ Body any }

func (s *Server) handleGetWorkflowRunGraph(ctx context.Context, input *GetWorkflowRunGraphInput) (*GetWorkflowRunGraphOutput, error) {
	run, err := s.tenantWorkflowRun(ctx, input.WorkflowRunID)
	if err != nil {
		return nil, lookupError(err, store.ErrWorkflowRunNotFound, "workflow run not found", "failed to get workflow run")
	}
	if err := requireProjectMatch(ctx, run.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run not found")
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.store.ListStepsByWorkflowVersionScoped(ctx, scope, run.WorkflowID, run.WorkflowVersion)
	if err != nil {
		return nil, internalError("failed to list workflow steps", err)
	}
	stepRuns, err := s.store.ListStepRunsByWorkflowRunScoped(ctx, scope, input.WorkflowRunID, 10000, nil)
	if err != nil {
		return nil, internalError("failed to list step runs", err)
	}

	runByRef := make(map[string]domain.WorkflowStepRun, len(stepRuns))
	for _, sr := range stepRuns {
		runByRef[sr.StepRef] = sr
	}

	now := time.Now()
	nodes := make([]workflowRunGraphNode, 0, len(steps))
	edges := make([]map[string]string, 0)
	roots := make([]string, 0)
	runnable := make([]string, 0)
	for _, st := range steps {
		sr := runByRef[st.StepRef]
		node := workflowRunGraphNode{StepRef: st.StepRef, Type: st.StepType, Status: sr.Status, DependsOn: st.DependsOn, Attempt: sr.Attempt}
		if sr.StartedAt != nil {
			node.StartedAt = sr.StartedAt
			if sr.FinishedAt != nil {
				node.DurationMS = sr.FinishedAt.Sub(*sr.StartedAt).Milliseconds()
			} else {
				node.DurationMS = now.Sub(*sr.StartedAt).Milliseconds()
			}
		}
		if sr.FinishedAt != nil {
			node.FinishedAt = sr.FinishedAt
		}
		nodes = append(nodes, node)
		if len(st.DependsOn) == 0 {
			roots = append(roots, st.StepRef)
		}
		if sr.Status == domain.StepPending || sr.Status == domain.StepWaiting {
			if sr.DepsRequired == sr.DepsCompleted {
				runnable = append(runnable, st.StepRef)
			}
		}
		for _, dep := range st.DependsOn {
			edges = append(edges, map[string]string{"from": dep, "to": st.StepRef})
		}
	}
	sort.Strings(roots)
	sort.Strings(runnable)
	criticalPath, estimatedDurationMS, estimatedRemainingMS := estimateWorkflowCriticalPath(steps, runByRef, now)

	return &GetWorkflowRunGraphOutput{Body: map[string]any{
		"workflow_run_id":            run.ID,
		"workflow_id":                run.WorkflowID,
		"version":                    run.WorkflowVersion,
		"nodes":                      nodes,
		"edges":                      edges,
		"roots":                      roots,
		"runnable":                   runnable,
		"critical_path":              criticalPath,
		"critical_path_estimate_ms":  estimatedDurationMS,
		"critical_path_remaining_ms": estimatedRemainingMS,
	}}, nil
}

type GetWorkflowRunExplainInput struct {
	WorkflowRunID string `path:"workflowRunID"`
	StepRef       string `query:"step_ref"`
	DecisionType  string `query:"decision_type"`
	Limit         string `query:"limit"`
	Cursor        string `query:"cursor"`
}
type GetWorkflowRunExplainOutput struct{ Body PaginatedResponse }

func (s *Server) handleGetWorkflowRunExplain(ctx context.Context, input *GetWorkflowRunExplainInput) (*GetWorkflowRunExplainOutput, error) {
	run, err := s.tenantWorkflowRun(ctx, input.WorkflowRunID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowRunNotFound) {
			return nil, huma.Error404NotFound("workflow run not found")
		}
		return nil, internalError("failed to get workflow run", err)
	}
	if err := requireProjectMatch(ctx, run.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run not found")
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	decisions, err := s.store.ListWorkflowStepDecisions(ctx, input.WorkflowRunID, input.StepRef, input.DecisionType, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list workflow decisions", err)
	}
	return &GetWorkflowRunExplainOutput{Body: paginatedResult(decisions, limit, func(d domain.WorkflowStepDecision) string {
		return rowCursor(d.CreatedAt, d.ID)
	})}, nil
}

type RetryWorkflowStepInput struct {
	WorkflowRunID string `path:"workflowRunID"`
	StepRef       string `path:"stepRef"`
}
type RetryWorkflowStepOutput struct{ Body any }

func (s *Server) handleRetryWorkflowStep(ctx context.Context, input *RetryWorkflowStepInput) (*RetryWorkflowStepOutput, error) {
	if s.workflowCallback == nil {
		return nil, huma.Error503ServiceUnavailable("workflow callback unavailable")
	}

	run, err := s.tenantWorkflowRun(ctx, input.WorkflowRunID)
	if err != nil {
		return nil, lookupError(err, store.ErrWorkflowRunNotFound, "workflow run not found", "failed to get workflow run")
	}
	if err := requireProjectMatch(ctx, run.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run not found")
	}
	if err := s.requireRunEnvironment(ctx, run); err != nil {
		return nil, err
	}

	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	stepRun, err := s.store.GetStepRunByWorkflowRunAndRefScoped(ctx, scope, input.WorkflowRunID, input.StepRef)
	if err != nil {
		return nil, lookupError(err, store.ErrWorkflowStepRunNotFound, "workflow step run not found", "failed to get workflow step run")
	}
	if stepRun == nil {
		return nil, huma.Error404NotFound("workflow step run not found")
	}
	if !stepRun.Status.IsTerminal() {
		return nil, huma.Error400BadRequest("step run must be terminal to retry")
	}

	if _, err := s.workflowCallback.ReopenSteps(ctx, run.ID, []string{input.StepRef}); err != nil {
		return nil, reopenError(err)
	}
	// ReopenSteps leaves a paused run paused: resuming it starts the step.
	if run.Status == domain.WfStatusPaused {
		if err := s.workflowCallback.ResumeWorkflowRun(ctx, input.WorkflowRunID); err != nil {
			return nil, resumeError(err)
		}
	}

	updated, _ := s.store.GetStepRunByWorkflowRunAndRefScoped(ctx, scope, input.WorkflowRunID, input.StepRef)

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowStepRetried, "workflow_step", stepRun.ID, map[string]any{
		"workflow_run_id": input.WorkflowRunID,
		"step_ref":        input.StepRef,
	})

	return &RetryWorkflowStepOutput{Body: map[string]any{"step_run": updated}}, nil
}

type ReplayWorkflowSubtreeInput struct {
	WorkflowRunID string `path:"workflowRunID"`
	StepRef       string `path:"stepRef"`
}
type ReplayWorkflowSubtreeOutput struct{ Body any }

func (s *Server) handleReplayWorkflowSubtree(ctx context.Context, input *ReplayWorkflowSubtreeInput) (*ReplayWorkflowSubtreeOutput, error) {
	if s.workflowCallback == nil {
		return nil, huma.Error503ServiceUnavailable("workflow callback unavailable")
	}
	run, err := s.tenantWorkflowRun(ctx, input.WorkflowRunID)
	if err != nil {
		return nil, lookupError(err, store.ErrWorkflowRunNotFound, "workflow run not found", "failed to get workflow run")
	}
	if err := requireProjectMatch(ctx, run.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run not found")
	}
	if err := s.requireRunEnvironment(ctx, run); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.store.ListStepsByWorkflowVersionScoped(ctx, scope, run.WorkflowID, run.WorkflowVersion)
	if err != nil {
		return nil, internalError("failed to list workflow steps", err)
	}
	children := map[string][]string{}
	exists := false
	for _, st := range steps {
		if st.StepRef == input.StepRef {
			exists = true
		}
		for _, dep := range st.DependsOn {
			children[dep] = append(children[dep], st.StepRef)
		}
	}
	if !exists {
		return nil, huma.Error404NotFound("step not found in workflow version")
	}
	toReset := map[string]struct{}{input.StepRef: {}}
	queue := []string{input.StepRef}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, ch := range children[cur] {
			if _, ok := toReset[ch]; ok {
				continue
			}
			toReset[ch] = struct{}{}
			queue = append(queue, ch)
		}
	}
	refs := make([]string, 0, len(toReset))
	for ref := range toReset {
		refs = append(refs, ref)
	}
	sort.Strings(refs)
	reset, err := s.workflowCallback.ReopenSteps(ctx, input.WorkflowRunID, refs)
	if err != nil {
		return nil, reopenError(err)
	}
	if run.Status == domain.WfStatusPaused {
		if err := s.workflowCallback.ResumeWorkflowRun(ctx, input.WorkflowRunID); err != nil {
			return nil, resumeError(err)
		}
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowRunSubtreeReplayed, "workflow_run", input.WorkflowRunID, map[string]any{
		"from_step_ref": input.StepRef,
		"reset_steps":   reset,
	})

	return &ReplayWorkflowSubtreeOutput{Body: map[string]any{"reset_steps": reset}}, nil
}

// resumeError is the answer to a run the engine did not resume.
func resumeError(err error) error {
	if errors.Is(err, domain.ErrWorkflowRunNotPaused) || errors.Is(err, store.ErrWorkflowRunStatusConflict) {
		return huma.Error409Conflict(domain.ErrWorkflowRunNotPaused.Error())
	}
	return internalError("failed to resume workflow run", err)
}

// reopenError is the answer to a retry or replay the engine did not reopen: a state it does not
// reopen is the caller's to change, anything else is ours.
func reopenError(err error) error {
	if errors.Is(err, domain.ErrReopenRefused) {
		return huma.Error409Conflict(err.Error())
	}
	return internalError("failed to reopen workflow steps", err)
}

type GetWorkflowRunTimelineInput struct {
	WorkflowRunID string `path:"workflowRunID"`
}
type GetWorkflowRunTimelineOutput struct{ Body domain.TimelineResponse }

func (s *Server) handleGetWorkflowRunTimeline(ctx context.Context, input *GetWorkflowRunTimelineInput) (*GetWorkflowRunTimelineOutput, error) {
	run, err := s.tenantWorkflowRun(ctx, input.WorkflowRunID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowRunNotFound) {
			return nil, huma.Error404NotFound("workflow run not found")
		}
		return nil, internalError("failed to get workflow run", err)
	}
	if err := requireProjectMatch(ctx, run.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run not found")
	}

	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	stepRuns, err := s.store.ListStepRunsByWorkflowRunScoped(ctx, scope, input.WorkflowRunID, 10000, nil)
	if err != nil {
		return nil, internalError("failed to list step runs", err)
	}

	resp := buildWorkflowRunTimeline(run, stepRuns, time.Now())
	return &GetWorkflowRunTimelineOutput{Body: resp}, nil
}

type BulkCancelWorkflowRunsRequest struct {
	WorkflowRunIDs []string `json:"workflow_run_ids" validate:"required,min=1,max=100"`
}
type BulkCancelWorkflowRunsInput struct {
	Body BulkCancelWorkflowRunsRequest
}
type BulkCancelWorkflowRunsOutput struct{ Body any }

func (s *Server) handleBulkCancelWorkflowRuns(ctx context.Context, input *BulkCancelWorkflowRunsInput) (*BulkCancelWorkflowRunsOutput, error) {
	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}
	if err := s.checkIDList(req.WorkflowRunIDs); err != nil {
		return nil, err
	}

	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}

	ids, err := s.runsInEnvironment(ctx, req.WorkflowRunIDs)
	if err != nil {
		return nil, err
	}

	now := time.Now()
	canceled, err := s.store.BulkCancelWorkflowRunsScoped(ctx, scope, ids, now)
	if err != nil {
		return nil, internalError("failed to cancel workflow runs", err)
	}

	// Cancel associated step runs and job runs for each canceled workflow run.
	for _, wrID := range canceled {
		if _, err := s.store.CancelNonTerminalStepRunsScoped(ctx, scope, wrID, now, "parent workflow canceled (bulk)"); err != nil {
			slog.Error("failed to cancel step runs", "workflow_run_id", wrID, "error", err)
		}
		if _, err := s.store.CancelJobRunsByWorkflowRunScoped(ctx, scope, wrID, now, "parent workflow canceled (bulk)"); err != nil {
			slog.Error("failed to cancel job runs", "workflow_run_id", wrID, "error", err)
		}
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowRunBulkCancelled, "workflow_run", "", map[string]any{
		"count":            len(canceled),
		"total":            len(req.WorkflowRunIDs),
		"workflow_run_ids": canceled,
	})

	return &BulkCancelWorkflowRunsOutput{Body: map[string]any{"canceled": len(canceled), "workflow_run_ids": canceled}}, nil
}

// runsInEnvironment keeps the runs an environment-scoped key may act on. A run
// of another environment is left out like a run that does not exist; a check
// that cannot be made fails the whole request.
func (s *Server) runsInEnvironment(ctx context.Context, ids []string) ([]string, error) {
	if environmentIDFromContext(ctx) == "" {
		return ids, nil
	}
	kept := make([]string, 0, len(ids))
	for _, id := range ids {
		run, err := s.tenantWorkflowRun(ctx, id)
		if errors.Is(err, store.ErrWorkflowRunNotFound) {
			continue
		}
		if err != nil {
			return nil, internalError("failed to get workflow run", err)
		}
		if requireProjectMatch(ctx, run.ProjectID) != nil {
			continue
		}
		err = s.startTargets().CheckRunEnvironment(ctx, accessActor(ctx), run.WorkflowID, run.WorkflowVersion)
		if errors.Is(err, access.ErrForbidden) {
			continue
		}
		if err != nil {
			return nil, accessError(err)
		}
		kept = append(kept, id)
	}
	return kept, nil
}

type BulkReplayWorkflowRunsRequest struct {
	WorkflowRunIDs []string `json:"workflow_run_ids" validate:"required,min=1,max=100"`
}
type BulkReplayWorkflowRunsInput struct {
	Body BulkReplayWorkflowRunsRequest
}
type BulkReplayWorkflowRunsOutput struct{ Body any }

func (s *Server) handleBulkReplayWorkflowRuns(ctx context.Context, input *BulkReplayWorkflowRunsInput) (*BulkReplayWorkflowRunsOutput, error) {
	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}

	if s.workflowEngine == nil {
		return nil, huma.Error503ServiceUnavailable("workflow engine not available")
	}
	if err := s.checkIDList(req.WorkflowRunIDs); err != nil {
		return nil, err
	}

	type replayResult struct {
		OriginalRunID string `json:"original_run_id"`
		NewRunID      string `json:"new_run_id,omitempty"`
		Status        string `json:"status"`
		Error         string `json:"error,omitempty"`
	}

	results := make([]replayResult, 0, len(req.WorkflowRunIDs))
	replayed := 0

	for _, wrID := range req.WorkflowRunIDs {
		// A savepoint of its own, so a retry that fails part way leaves no
		// run behind and the others replay.
		var newRun *domain.WorkflowRun
		err := s.withTriggerTx(ctx, nil, func(itemCtx context.Context, _ store.DBTX) error {
			var err error
			_, newRun, err = s.retryWorkflowRun(itemCtx, wrID)
			return err
		})
		if err != nil {
			message, _ := itemFailure(ctx, "bulk replay workflow run", err, "workflow_run_id", wrID)
			results = append(results, replayResult{OriginalRunID: wrID, Status: "failed", Error: message})
			continue
		}
		results = append(results, replayResult{OriginalRunID: wrID, NewRunID: newRun.ID, Status: "replayed"})
		replayed++
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowRunBulkReplayed, "workflow_run", "", map[string]any{
		"count":            replayed,
		"total":            len(req.WorkflowRunIDs),
		"workflow_run_ids": req.WorkflowRunIDs,
	})

	return &BulkReplayWorkflowRunsOutput{Body: map[string]any{"results": results, "total": len(req.WorkflowRunIDs), "replayed": replayed}}, nil
}
