package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

type approvePipelineStepRequest struct {
	Approver string `json:"approver,omitempty"` // deprecated: ignored, approver is taken from auth context
}

type skipStepRequest struct {
	Reason string `json:"reason,omitempty"`
}

type forceCompleteStepRequest struct {
	Result json.RawMessage `json:"result,omitempty"`
}

type ListPipelineRunsInput struct {
	PipelineID string `path:"pipelineID"`
	Limit      string `query:"limit"`
	Cursor     string `query:"cursor"`
}
type ListPipelineRunsOutput struct{ Body PaginatedResponse }

func (s *Server) handleListPipelineRuns(ctx context.Context, input *ListPipelineRunsInput) (*ListPipelineRunsOutput, error) {
	// Verify the parent pipeline belongs to the caller's project.
	wf, err := s.ownedPipeline(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	scope, err := requestScopeIn(ctx, wf.ProjectID)
	if err != nil {
		return nil, err
	}
	runs, err := s.pipelineRunStore().ListPipelineRunsScoped(ctx, scope, input.PipelineID, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list pipeline runs", err)
	}

	return &ListPipelineRunsOutput{Body: paginatedResult(runs, limit, func(run domain.PipelineRun) string {
		return rowCursor(run.CreatedAt, run.ID)
	})}, nil
}

type ListPipelineRunsByProjectInput struct {
	TagKey   string `query:"tag_key"`
	TagValue string `query:"tag_value"`
	Status   string `query:"status"`
	Limit    string `query:"limit"`
	Cursor   string `query:"cursor"`
}
type ListPipelineRunsByProjectOutput struct{ Body PaginatedResponse }

func (s *Server) handleListPipelineRunsByProject(ctx context.Context, input *ListPipelineRunsByProjectInput) (*ListPipelineRunsByProjectOutput, error) {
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

	var status *domain.PipelineRunStatus
	if input.Status != "" {
		parsed := domain.PipelineRunStatus(input.Status)
		if !parsed.IsValid() {
			return nil, huma.Error400BadRequest("status is invalid")
		}
		status = &parsed
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}

	var runs []domain.PipelineRun
	if input.TagKey != "" {
		runs, err = s.pipelineRunStore().ListPipelineRunsByTagScoped(ctx, scope, input.TagKey, input.TagValue, limit+1, cursor)
	} else {
		runs, err = s.pipelineRunStore().ListPipelineRunsByProjectScoped(ctx, scope, status, limit+1, cursor)
	}
	if err != nil {
		return nil, internalError("failed to list pipeline runs", err)
	}

	return &ListPipelineRunsByProjectOutput{Body: paginatedResult(runs, limit, func(run domain.PipelineRun) string {
		return rowCursor(run.CreatedAt, run.ID)
	})}, nil
}

type GetPipelineRunInput struct {
	PipelineRunID string `path:"pipelineRunID"`
}
type GetPipelineRunOutput struct{ Body *domain.PipelineRun }

func (s *Server) handleGetPipelineRun(ctx context.Context, input *GetPipelineRunInput) (*GetPipelineRunOutput, error) {
	run, err := findPipelineRunWith(ctx, input.PipelineRunID, s.getPipelineRunWithStatusReadModel)
	if err != nil {
		return nil, lookupError(err, store.ErrPipelineRunNotFound, "pipeline run not found", "failed to get pipeline run")
	}

	return &GetPipelineRunOutput{Body: run}, nil
}

type CancelPipelineRunInput struct {
	PipelineRunID string `path:"pipelineRunID"`
}
type CancelPipelineRunOutput struct{ Body *domain.PipelineRun }

func (s *Server) handleCancelPipelineRun(ctx context.Context, input *CancelPipelineRunInput) (*CancelPipelineRunOutput, error) {
	run, err := s.ownedPipelineRunToAct(ctx, input.PipelineRunID)
	if err != nil {
		return nil, err
	}

	if run.Status.IsTerminal() {
		return nil, huma.Error400BadRequest("pipeline run already in terminal state")
	}

	if s.pipelineCallback == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline engine not available")
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	ended, err := s.pipelineCallback.EndRuns(ctx, scope, []string{run.ID}, domain.PipelineRunEnd{
		Status: domain.WfStatusCanceled,
		Error:  "canceled by user",
		Reason: "pipeline canceled by user",
	})
	if err != nil {
		return nil, internalError("failed to cancel pipeline run", err)
	}
	if len(ended) == 0 {
		// The run finished since it was read.
		return nil, huma.Error409Conflict("failed to cancel pipeline run")
	}

	updatedRun, err := s.tenantPipelineRun(ctx, run.ID)
	if err != nil {
		return nil, internalError("failed to get updated pipeline run", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionPipelineRunCancelled, "pipeline_run", run.ID, map[string]any{
		fieldPipelineID:     run.PipelineID,
		fieldPreviousStatus: string(run.Status),
	})

	return &CancelPipelineRunOutput{Body: updatedRun}, nil
}

type PausePipelineRunInput struct {
	PipelineRunID string `path:"pipelineRunID"`
}
type PausePipelineRunOutput struct{ Body *domain.PipelineRun }

func (s *Server) handlePausePipelineRun(ctx context.Context, input *PausePipelineRunInput) (*PausePipelineRunOutput, error) {
	run, err := s.ownedPipelineRunToAct(ctx, input.PipelineRunID)
	if err != nil {
		return nil, err
	}
	if run.Status.IsTerminal() {
		return nil, huma.Error400BadRequest("pipeline run already in terminal state")
	}
	if run.Status == domain.WfStatusPaused {
		return &PausePipelineRunOutput{Body: run}, nil
	}
	if run.Status != domain.WfStatusRunning {
		return nil, huma.Error400BadRequest("pipeline run can only be paused from running state")
	}

	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.pipelineRunStore().UpdatePipelineRunStatusScoped(ctx, scope, run.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil); err != nil {
		return nil, huma.Error409Conflict("failed to pause pipeline run")
	}

	// Mark affected job runs so resume knows to re-dispatch them (non-fatal).
	if _, markErr := s.pipelineRunStore().MarkJobRunsPausedByPipelineRun(ctx, run.ID); markErr != nil {
		slog.Warn("failed to mark job runs paused", fieldPipelineRunID, run.ID, fieldError, markErr)
	}

	updatedRun, err := s.tenantPipelineRun(ctx, run.ID)
	if err != nil {
		return nil, internalError("failed to get updated pipeline run", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionPipelineRunPaused, "pipeline_run", run.ID, map[string]any{
		fieldPipelineID: run.PipelineID,
	})

	return &PausePipelineRunOutput{Body: updatedRun}, nil
}

type ResumePipelineRunInput struct {
	PipelineRunID string `path:"pipelineRunID"`
}
type ResumePipelineRunOutput struct{ Body *domain.PipelineRun }

func (s *Server) handleResumePipelineRun(ctx context.Context, input *ResumePipelineRunInput) (*ResumePipelineRunOutput, error) {
	if s.pipelineCallback == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline callback unavailable")
	}

	run, err := s.ownedPipelineRunToAct(ctx, input.PipelineRunID)
	if err != nil {
		return nil, err
	}
	if run.Status != domain.WfStatusPaused {
		return nil, huma.Error400BadRequest("pipeline run is not paused")
	}

	if err := s.pipelineCallback.ResumePipelineRun(ctx, input.PipelineRunID); err != nil {
		return nil, resumeError(err)
	}

	updatedRun, err := s.tenantPipelineRun(ctx, run.ID)
	if err != nil {
		return nil, internalError("failed to get updated pipeline run", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionPipelineRunResumed, "pipeline_run", run.ID, map[string]any{
		fieldPipelineID: run.PipelineID,
	})

	return &ResumePipelineRunOutput{Body: updatedRun}, nil
}

type GetPipelineRunLabelsInput struct {
	PipelineRunID string `path:"pipelineRunID"`
}
type GetPipelineRunLabelsOutput struct{ Body any }

func (s *Server) handleGetPipelineRunLabels(ctx context.Context, input *GetPipelineRunLabelsInput) (*GetPipelineRunLabelsOutput, error) {
	if _, err := s.ownedPipelineRun(ctx, input.PipelineRunID); err != nil {
		return nil, err
	}

	labels, err := s.pipelineRunStore().ListPipelineRunLabels(ctx, input.PipelineRunID)
	if err != nil {
		return nil, internalError("failed to list pipeline run labels", err)
	}
	return &GetPipelineRunLabelsOutput{Body: map[string]any{"labels": labels}}, nil
}

type ListPipelineStepRunsInput struct {
	PipelineRunID string `path:"pipelineRunID"`
	Limit         string `query:"limit"`
	Cursor        string `query:"cursor"`
}
type ListPipelineStepRunsOutput struct{ Body PaginatedResponse }

func (s *Server) handleListPipelineStepRuns(ctx context.Context, input *ListPipelineStepRunsInput) (*ListPipelineStepRunsOutput, error) {
	run, err := s.ownedPipelineRun(ctx, input.PipelineRunID)
	if err != nil {
		return nil, err
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	stepRuns, err := s.visibleStepRuns(ctx, run.ProjectID, input.PipelineRunID, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list pipeline step runs", err)
	}

	return &ListPipelineStepRunsOutput{Body: paginatedResult(stepRuns, limit, func(sr domain.PipelineStepRun) string {
		return rowCursor(sr.CreatedAt, sr.ID)
	})}, nil
}

// stepActionError answers a failed approve, skip or force-complete: what the
// step does not allow is the caller's to know, and anything else is ours.
func stepActionError(failed string, err error) error {
	if refused, ok := errors.AsType[*pipelines.StepRefusedError](err); ok {
		return huma.Error400BadRequest(refused.Error())
	}
	return internalError(failed, err)
}

type ApprovePipelineStepInput struct {
	PipelineRunID string                     `path:"pipelineRunID"`
	StepRef       string                     `path:"stepRef"`
	Body          approvePipelineStepRequest `json:"body"`
}
type ApprovePipelineStepOutput struct{ Body any }

func (s *Server) handleApprovePipelineStep(ctx context.Context, input *ApprovePipelineStepInput) (*ApprovePipelineStepOutput, error) {
	if s.pipelineCallback == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline callback unavailable")
	}

	run, err := s.ownedPipelineRunToAct(ctx, input.PipelineRunID)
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

	if err := s.pipelineCallback.ApproveStep(ctx, input.PipelineRunID, input.StepRef, approver); err != nil {
		return nil, stepActionError("failed to approve pipeline step", err)
	}

	stepRun, err := s.pipelineRunStore().GetStepRunByPipelineRunAndRefScoped(ctx, scope, input.PipelineRunID, input.StepRef)
	if err != nil {
		return nil, internalError("failed to fetch pipeline step run", err)
	}
	approval, err := s.pipelineRunStore().GetPipelineStepApprovalByStepRunID(ctx, stepRun.ID)
	if err != nil {
		return nil, internalError("failed to fetch pipeline step approval", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionPipelineStepApproved, "pipeline_step", stepRun.ID, map[string]any{
		fieldPipelineRunID: input.PipelineRunID,
		fieldStepRef:       input.StepRef,
		"approver":         approver,
	})

	return &ApprovePipelineStepOutput{Body: map[string]any{
		fieldStepRun: stepRun,
		"approval":   approval,
	}}, nil
}

type SkipPipelineStepInput struct {
	PipelineRunID string          `path:"pipelineRunID"`
	StepRef       string          `path:"stepRef"`
	Body          skipStepRequest `json:"body"`
}
type SkipPipelineStepOutput struct{ Body any }

func (s *Server) handleSkipPipelineStep(ctx context.Context, input *SkipPipelineStepInput) (*SkipPipelineStepOutput, error) {
	if s.pipelineCallback == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline callback unavailable")
	}

	run, err := s.ownedPipelineRunToAct(ctx, input.PipelineRunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}

	if err := s.pipelineCallback.SkipStep(ctx, input.PipelineRunID, input.StepRef, input.Body.Reason, actorFromContext(ctx)); err != nil {
		return nil, stepActionError("failed to skip pipeline step", err)
	}

	stepRun, err := s.pipelineRunStore().GetStepRunByPipelineRunAndRefScoped(ctx, scope, input.PipelineRunID, input.StepRef)
	if err != nil {
		return nil, internalError("failed to fetch pipeline step run", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionPipelineStepSkipped, "pipeline_step", stepRun.ID, map[string]any{
		fieldPipelineRunID: input.PipelineRunID,
		fieldStepRef:       input.StepRef,
		fieldReason:        input.Body.Reason,
	})

	return &SkipPipelineStepOutput{Body: map[string]any{fieldStepRun: stepRun}}, nil
}

type ForceCompletePipelineStepInput struct {
	PipelineRunID string                   `path:"pipelineRunID"`
	StepRef       string                   `path:"stepRef"`
	Body          forceCompleteStepRequest `json:"body"`
}
type ForceCompletePipelineStepOutput struct{ Body any }

func (s *Server) handleForceCompletePipelineStep(ctx context.Context, input *ForceCompletePipelineStepInput) (*ForceCompletePipelineStepOutput, error) {
	if s.pipelineCallback == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline callback unavailable")
	}

	run, err := s.ownedPipelineRunToAct(ctx, input.PipelineRunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}

	if err := s.pipelineCallback.ForceCompleteStep(ctx, input.PipelineRunID, input.StepRef, input.Body.Result); err != nil {
		return nil, stepActionError("failed to force-complete pipeline step", err)
	}

	stepRun, err := s.pipelineRunStore().GetStepRunByPipelineRunAndRefScoped(ctx, scope, input.PipelineRunID, input.StepRef)
	if err != nil {
		return nil, internalError("failed to fetch pipeline step run", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionPipelineStepForceCompleted, "pipeline_step", stepRun.ID, map[string]any{
		fieldPipelineRunID: input.PipelineRunID,
		fieldStepRef:       input.StepRef,
	})

	return &ForceCompletePipelineStepOutput{Body: map[string]any{fieldStepRun: stepRun}}, nil
}

type RetryPipelineRunInput struct {
	PipelineRunID string `path:"pipelineRunID"`
}
type RetryPipelineRunOutput struct{ Body *domain.PipelineRun }

func (s *Server) handleRetryPipelineRun(ctx context.Context, input *RetryPipelineRunInput) (*RetryPipelineRunOutput, error) {
	if s.pipelineEngine == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline engine unavailable")
	}

	run, newRun, err := s.retryPipelineRun(ctx, input.PipelineRunID)
	if err != nil {
		return nil, err
	}

	s.emitAuditEvent(ctx, domain.AuditActionPipelineRunRetried, "pipeline_run", newRun.ID, map[string]any{
		fieldOriginalRunID: input.PipelineRunID,
		fieldPipelineID:    run.PipelineID,
	})

	return &RetryPipelineRunOutput{Body: newRun}, nil
}

// retryPipelineRun starts the retry of a pipeline run the caller may retry. The
// single and the bulk route run it.
func (s *Server) retryPipelineRun(ctx context.Context, pipelineRunID string) (original, retry *domain.PipelineRun, err error) {
	run, err := s.ownedPipelineRunToAct(ctx, pipelineRunID)
	if err != nil {
		return nil, nil, err
	}
	if !run.Status.IsTerminal() {
		return nil, nil, huma.Error400BadRequest("can only retry a pipeline run in terminal state")
	}

	newRun, err := s.pipelineEngine.RetryPipelineRun(ctx, pipelineRunID)
	switch {
	case errors.Is(err, domain.ErrPipelineRunLimit):
		return nil, nil, huma.Error409Conflict("pipeline is at max_concurrent_runs")
	case errors.Is(err, domain.ErrPipelineDisabled):
		return nil, nil, huma.Error409Conflict("pipeline is disabled")
	case err != nil:
		return nil, nil, internalError("failed to retry pipeline run", err)
	}
	return run, newRun, nil
}

type pipelineRunGraphNode struct {
	StepRef    string                  `json:"step_ref"`
	Type       domain.PipelineStepType `json:"type"`
	Status     domain.StepRunStatus    `json:"status"`
	DependsOn  []string                `json:"depends_on,omitempty"`
	Attempt    int                     `json:"attempt"`
	StartedAt  *time.Time              `json:"started_at,omitempty"`
	FinishedAt *time.Time              `json:"finished_at,omitempty"`
	DurationMS int64                   `json:"duration_ms,omitempty"`
}

type GetPipelineRunGraphInput struct {
	PipelineRunID string `path:"pipelineRunID"`
}
type GetPipelineRunGraphOutput struct{ Body any }

// maxGraphStepRuns is the most step runs one graph or retry answer reads.
const maxGraphStepRuns = 10000

func (s *Server) handleGetPipelineRunGraph(ctx context.Context, input *GetPipelineRunGraphInput) (*GetPipelineRunGraphOutput, error) {
	run, err := s.ownedPipelineRun(ctx, input.PipelineRunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.pipelineStore().ListStepsByPipelineVersionScoped(ctx, scope, run.PipelineID, run.PipelineVersion)
	if err != nil {
		return nil, internalError("failed to list pipeline steps", err)
	}
	stepRuns, err := s.visibleStepRuns(ctx, run.ProjectID, input.PipelineRunID, maxGraphStepRuns, nil)
	if err != nil {
		return nil, internalError("failed to list step runs", err)
	}

	runByRef := make(map[string]domain.PipelineStepRun, len(stepRuns))
	for i := range stepRuns {
		sr := &stepRuns[i]
		runByRef[sr.StepRef] = *sr
	}

	now := time.Now()
	nodes, edges, roots, runnable := pipelineRunGraph(steps, runByRef, now)
	criticalPath, estimatedDurationMS, estimatedRemainingMS := estimatePipelineCriticalPath(steps, runByRef, now)

	return &GetPipelineRunGraphOutput{Body: map[string]any{
		fieldPipelineRunID:           run.ID,
		fieldPipelineID:              run.PipelineID,
		fieldVersion:                 run.PipelineVersion,
		"nodes":                      nodes,
		"edges":                      edges,
		"roots":                      roots,
		"runnable":                   runnable,
		"critical_path":              criticalPath,
		"critical_path_estimate_ms":  estimatedDurationMS,
		"critical_path_remaining_ms": estimatedRemainingMS,
	}}, nil
}

// pipelineRunGraph is the run's steps as nodes and edges, with the steps nothing
// precedes and those ready to run.
func pipelineRunGraph(steps []domain.PipelineStep, runByRef map[string]domain.PipelineStepRun, now time.Time) (nodes []pipelineRunGraphNode, edges []map[string]string, roots, runnable []string) {
	nodes = make([]pipelineRunGraphNode, 0, len(steps))
	edges = make([]map[string]string, 0)
	roots = make([]string, 0)
	runnable = make([]string, 0)
	for i := range steps {
		st := &steps[i]
		sr := runByRef[st.StepRef]
		nodes = append(nodes, pipelineRunNode(st, sr, now))
		if len(st.DependsOn) == 0 {
			roots = append(roots, st.StepRef)
		}
		if sr.Status == domain.StepPending || sr.Status == domain.StepWaiting {
			if sr.DepsRequired == sr.DepsCompleted {
				runnable = append(runnable, st.StepRef)
			}
		}
		for _, dep := range st.DependsOn {
			edges = append(edges, map[string]string{fieldFrom: dep, "to": st.StepRef})
		}
	}
	sort.Strings(roots)
	sort.Strings(runnable)
	return nodes, edges, roots, runnable
}

func pipelineRunNode(st *domain.PipelineStep, sr domain.PipelineStepRun, now time.Time) pipelineRunGraphNode {
	node := pipelineRunGraphNode{StepRef: st.StepRef, Type: st.StepType, Status: sr.Status, DependsOn: st.DependsOn, Attempt: sr.Attempt}
	node.StartedAt, node.FinishedAt = sr.StartedAt, sr.FinishedAt
	node.DurationMS = elapsedMillis(sr.StartedAt, sr.FinishedAt, now)
	return node
}

type GetPipelineRunExplainInput struct {
	PipelineRunID string `path:"pipelineRunID"`
	StepRef       string `query:"step_ref"`
	DecisionType  string `query:"decision_type"`
	Limit         string `query:"limit"`
	Cursor        string `query:"cursor"`
}
type GetPipelineRunExplainOutput struct{ Body PaginatedResponse }

func (s *Server) handleGetPipelineRunExplain(ctx context.Context, input *GetPipelineRunExplainInput) (*GetPipelineRunExplainOutput, error) {
	if _, err := s.ownedPipelineRun(ctx, input.PipelineRunID); err != nil {
		return nil, err
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	decisions, err := s.pipelineRunStore().ListPipelineStepDecisions(ctx, input.PipelineRunID, input.StepRef, input.DecisionType, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list pipeline decisions", err)
	}
	return &GetPipelineRunExplainOutput{Body: paginatedResult(decisions, limit, func(d domain.PipelineStepDecision) string {
		return rowCursor(d.CreatedAt, d.ID)
	})}, nil
}

type RetryPipelineStepInput struct {
	PipelineRunID string `path:"pipelineRunID"`
	StepRef       string `path:"stepRef"`
}
type RetryPipelineStepOutput struct{ Body any }

func (s *Server) handleRetryPipelineStep(ctx context.Context, input *RetryPipelineStepInput) (*RetryPipelineStepOutput, error) {
	if s.pipelineCallback == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline callback unavailable")
	}

	run, err := s.ownedPipelineRunToAct(ctx, input.PipelineRunID)
	if err != nil {
		return nil, err
	}

	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	stepRun, err := s.pipelineRunStore().GetStepRunByPipelineRunAndRefScoped(ctx, scope, input.PipelineRunID, input.StepRef)
	if err != nil {
		return nil, lookupError(err, store.ErrPipelineStepRunNotFound, "pipeline step run not found", "failed to get pipeline step run")
	}
	if stepRun == nil {
		return nil, huma.Error404NotFound("pipeline step run not found")
	}
	if !stepRun.Status.IsTerminal() {
		return nil, huma.Error400BadRequest("step run must be terminal to retry")
	}

	if _, err := s.pipelineCallback.ReopenSteps(ctx, run.ID, []string{input.StepRef}); err != nil {
		return nil, reopenError(err)
	}
	// ReopenSteps leaves a paused run paused: resuming it starts the step.
	if run.Status == domain.WfStatusPaused {
		if err := s.pipelineCallback.ResumePipelineRun(ctx, input.PipelineRunID); err != nil {
			return nil, resumeError(err)
		}
	}

	updated, _ := s.pipelineRunStore().GetStepRunByPipelineRunAndRefScoped(ctx, scope, input.PipelineRunID, input.StepRef)

	s.emitAuditEvent(ctx, domain.AuditActionPipelineStepRetried, "pipeline_step", stepRun.ID, map[string]any{
		fieldPipelineRunID: input.PipelineRunID,
		fieldStepRef:       input.StepRef,
	})

	return &RetryPipelineStepOutput{Body: map[string]any{fieldStepRun: updated}}, nil
}

type ReplayPipelineSubtreeInput struct {
	PipelineRunID string `path:"pipelineRunID"`
	StepRef       string `path:"stepRef"`
}
type ReplayPipelineSubtreeOutput struct{ Body any }

func (s *Server) handleReplayPipelineSubtree(ctx context.Context, input *ReplayPipelineSubtreeInput) (*ReplayPipelineSubtreeOutput, error) {
	if s.pipelineCallback == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline callback unavailable")
	}
	run, err := s.ownedPipelineRunToAct(ctx, input.PipelineRunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.pipelineStore().ListStepsByPipelineVersionScoped(ctx, scope, run.PipelineID, run.PipelineVersion)
	if err != nil {
		return nil, internalError("failed to list pipeline steps", err)
	}
	refs, found := pipelineSubtreeRefs(steps, input.StepRef)
	if !found {
		return nil, huma.Error404NotFound("step not found in pipeline version")
	}
	reset, err := s.pipelineCallback.ReopenSteps(ctx, input.PipelineRunID, refs)
	if err != nil {
		return nil, reopenError(err)
	}
	if run.Status == domain.WfStatusPaused {
		if err := s.pipelineCallback.ResumePipelineRun(ctx, input.PipelineRunID); err != nil {
			return nil, resumeError(err)
		}
	}

	s.emitAuditEvent(ctx, domain.AuditActionPipelineRunSubtreeReplayed, "pipeline_run", input.PipelineRunID, map[string]any{
		"from_step_ref": input.StepRef,
		"reset_steps":   reset,
	})

	return &ReplayPipelineSubtreeOutput{Body: map[string]any{"reset_steps": reset}}, nil
}

// pipelineSubtreeRefs is the step named from and every step that depends on it,
// directly or not, sorted. It reports false when no step has that ref.
func pipelineSubtreeRefs(steps []domain.PipelineStep, from string) ([]string, bool) {
	children := map[string][]string{}
	exists := false
	for i := range steps {
		st := &steps[i]
		if st.StepRef == from {
			exists = true
		}
		for _, dep := range st.DependsOn {
			children[dep] = append(children[dep], st.StepRef)
		}
	}
	if !exists {
		return nil, false
	}
	toReset := map[string]struct{}{from: {}}
	queue := []string{from}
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
	return refs, true
}

// resumeError is the answer to a run the engine did not resume.
func resumeError(err error) error {
	if errors.Is(err, domain.ErrPipelineRunNotPaused) || errors.Is(err, store.ErrPipelineRunStatusConflict) {
		return huma.Error409Conflict(domain.ErrPipelineRunNotPaused.Error())
	}
	return internalError("failed to resume pipeline run", err)
}

// reopenError is the answer to a retry or replay the engine did not reopen: a state it does not
// reopen is the caller's to change, anything else is ours.
func reopenError(err error) error {
	if errors.Is(err, domain.ErrReopenRefused) {
		return huma.Error409Conflict(err.Error())
	}
	return internalError("failed to reopen pipeline steps", err)
}

type GetPipelineRunTimelineInput struct {
	PipelineRunID string `path:"pipelineRunID"`
}
type GetPipelineRunTimelineOutput struct{ Body domain.TimelineResponse }

func (s *Server) handleGetPipelineRunTimeline(ctx context.Context, input *GetPipelineRunTimelineInput) (*GetPipelineRunTimelineOutput, error) {
	run, err := s.ownedPipelineRun(ctx, input.PipelineRunID)
	if err != nil {
		return nil, err
	}

	stepRuns, err := s.visibleStepRuns(ctx, run.ProjectID, input.PipelineRunID, maxGraphStepRuns, nil)
	if err != nil {
		return nil, internalError("failed to list step runs", err)
	}

	resp := buildPipelineRunTimeline(run, stepRuns, time.Now())
	return &GetPipelineRunTimelineOutput{Body: resp}, nil
}
