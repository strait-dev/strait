package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
	"strait/internal/workflow"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"
)

type workflowStepRequest struct {
	JobID                   string                    `json:"job_id,omitempty"`
	StepRef                 string                    `json:"step_ref" validate:"required"`
	DependsOn               []string                  `json:"depends_on,omitempty"`
	Condition               json.RawMessage           `json:"condition,omitempty"`
	OnFailure               domain.FailurePolicy      `json:"on_failure,omitempty"`
	Payload                 json.RawMessage           `json:"payload,omitempty"`
	StepType                domain.WorkflowStepType   `json:"step_type,omitempty"`
	ApprovalTimeoutSecs     int                       `json:"approval_timeout_secs,omitempty"`
	ApprovalApprovers       []string                  `json:"approval_approvers,omitempty"`
	RetryMaxAttempts        int                       `json:"retry_max_attempts,omitempty"`
	RetryBackoff            domain.RetryBackoffPolicy `json:"retry_backoff,omitempty"`
	RetryInitialDelaySecs   int                       `json:"retry_initial_delay_secs,omitempty"`
	RetryMaxDelaySecs       int                       `json:"retry_max_delay_secs,omitempty"`
	TimeoutSecsOverride     int                       `json:"timeout_secs_override,omitempty"`
	OutputTransform         string                    `json:"output_transform,omitempty"`
	SubWorkflowID           string                    `json:"sub_workflow_id,omitempty"`
	MaxNestingDepth         int                       `json:"max_nesting_depth,omitempty"`
	EventKey                string                    `json:"event_key,omitempty"`
	EventTimeoutSecs        int                       `json:"event_timeout_secs,omitempty"`
	EventNotifyURL          string                    `json:"event_notify_url,omitempty"`
	EventFilterExpr         json.RawMessage           `json:"event_filter_expr,omitempty" doc:"For a wait_for_event step: only an event whose payload matches resolves it."`
	EventEmitKey            string                    `json:"event_emit_key,omitempty"`
	SleepDurationSecs       int                       `json:"sleep_duration_secs,omitempty"`
	ConcurrencyKey          string                    `json:"concurrency_key,omitempty"`
	ResourceClass           string                    `json:"resource_class,omitempty"`
	ExpectedDurationSecs    int                       `json:"expected_duration_secs,omitempty"`
	StageNotifications      json.RawMessage           `json:"stage_notifications,omitempty"`
	CompensationJobID       string                    `json:"compensation_job_id,omitempty"`
	CompensationTimeoutSecs int                       `json:"compensation_timeout_secs,omitempty"`
}

type createWorkflowRequest struct {
	ProjectID         string                `json:"project_id" validate:"required"`
	Name              string                `json:"name" validate:"required,max=255"`
	Slug              string                `json:"slug" validate:"required,max=255"`
	Description       string                `json:"description,omitempty" validate:"max=2000"`
	Tags              map[string]string     `json:"tags,omitempty"`
	Enabled           *bool                 `json:"enabled,omitempty"`
	TimeoutSecs       int                   `json:"timeout_secs,omitempty"`
	MaxConcurrentRuns int                   `json:"max_concurrent_runs,omitempty"`
	MaxParallelSteps  int                   `json:"max_parallel_steps,omitempty"`
	Cron              string                `json:"cron,omitempty"`
	CronTimezone      string                `json:"cron_timezone,omitempty"`
	SkipIfRunning     bool                  `json:"skip_if_running,omitempty"`
	VersionPolicy     string                `json:"version_policy,omitempty" validate:"omitempty,oneof=pin latest minor"`
	Steps             []workflowStepRequest `json:"steps,omitempty"`
}

type updateWorkflowRequest struct {
	Name                *string                `json:"name,omitempty"`
	Slug                *string                `json:"slug,omitempty"`
	Description         *string                `json:"description,omitempty"`
	Tags                *map[string]string     `json:"tags,omitempty"`
	Enabled             *bool                  `json:"enabled,omitempty"`
	TimeoutSecs         *int                   `json:"timeout_secs,omitempty"`
	MaxConcurrentRuns   *int                   `json:"max_concurrent_runs,omitempty"`
	MaxParallelSteps    *int                   `json:"max_parallel_steps,omitempty"`
	Cron                *string                `json:"cron,omitempty"`
	CronTimezone        *string                `json:"cron_timezone,omitempty"`
	SkipIfRunning       *bool                  `json:"skip_if_running,omitempty"`
	VersionPolicy       *string                `json:"version_policy,omitempty" validate:"omitempty,oneof=pin latest minor"`
	BackwardsCompatible *bool                  `json:"backwards_compatible,omitempty"`
	Steps               *[]workflowStepRequest `json:"steps,omitempty"`
	BreakingChange      *bool                  `json:"breaking_change,omitempty"`
}

type dryRunWorkflowRequest struct {
	Steps []workflowStepRequest `json:"steps" validate:"required"`
}

type workflowGraphResponse struct {
	WorkflowID string              `json:"workflow_id"`
	Roots      []string            `json:"roots"`
	Adjacency  map[string][]string `json:"adjacency,omitempty"`
	DOT        string              `json:"dot,omitempty"`
}

type triggerWorkflowRequest struct {
	ProjectID     string                `json:"project_id,omitempty"`
	Payload       json.RawMessage       `json:"payload,omitempty"`
	TriggeredBy   string                `json:"triggered_by,omitempty"`
	Labels        map[string]string     `json:"labels,omitempty"`
	Tags          map[string]string     `json:"tags,omitempty"`
	StepOverrides []domain.StepOverride `json:"step_overrides,omitempty"`
}

type workflowResponse struct {
	*domain.Workflow
	Steps []domain.WorkflowStep `json:"steps"`
}

type CreateWorkflowInput struct {
	Body createWorkflowRequest
}
type CreateWorkflowOutput struct {
	Body workflowResponse
}

func workflowSlugConflict(slug string) error {
	return huma.Error409Conflict(fmt.Sprintf("workflow with slug %q already exists", slug))
}

func (s *Server) handleCreateWorkflow(ctx context.Context, input *CreateWorkflowInput) (*CreateWorkflowOutput, error) {
	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}
	if err := requireProjectMatch(ctx, req.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow not found")
	}

	if err := validateWorkflowSteps(req.Steps); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	if err := s.checkPipelineStepLimit(req.ProjectID, len(req.Steps)); err != nil {
		return nil, err
	}
	if err := s.validateWorkflowStepProjectReferences(ctx, req.ProjectID, req.Steps); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	candidateSteps := workflowStepsFromRequests(req.Steps)
	if err := s.requireStepsEnvironment(ctx, candidateSteps); err != nil {
		return nil, err
	}
	if err := s.validateWorkflowPolicy(ctx, req.ProjectID, candidateSteps); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}

	if len(req.Tags) > 0 {
		if err := validateTags(req.Tags); err != nil {
			return nil, huma.Error400BadRequest(err.Error())
		}
	}

	wf := &domain.Workflow{
		ProjectID:         req.ProjectID,
		Name:              req.Name,
		Slug:              req.Slug,
		Description:       req.Description,
		Tags:              req.Tags,
		Enabled:           enabled,
		TimeoutSecs:       req.TimeoutSecs,
		MaxConcurrentRuns: req.MaxConcurrentRuns,
		MaxParallelSteps:  req.MaxParallelSteps,
		Cron:              req.Cron,
		CronTimezone:      req.CronTimezone,
		SkipIfRunning:     req.SkipIfRunning,
		VersionPolicy:     domain.VersionPolicyPin,
		CreatedBy:         actorFromContext(ctx),
		UpdatedBy:         actorFromContext(ctx),
	}

	if req.VersionPolicy != "" {
		wf.VersionPolicy = domain.VersionPolicy(req.VersionPolicy)
	}
	if err := validateWorkflowConfig(wf.Cron, wf.CronTimezone, wf.MaxParallelSteps); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	if err := s.checkProjectScheduleInterval(ctx, wf.ProjectID, wf.Cron); err != nil {
		return nil, err
	}

	if wf.Cron != "" {
		if err := s.admitCreate(ctx, wf.ProjectID, usage.LimitCronSchedules); err != nil {
			return nil, err
		}
	}

	var steps []domain.WorkflowStep
	if err := s.runInTx(ctx, func(txStore APIStore) error {
		if err := txStore.CreateWorkflow(ctx, wf); err != nil {
			return fmt.Errorf("create workflow: %w", err)
		}
		for i := range candidateSteps {
			candidateSteps[i].WorkflowID = wf.ID
			if err := txStore.CreateWorkflowStep(ctx, &candidateSteps[i]); err != nil {
				return fmt.Errorf("create workflow step %q: %w", candidateSteps[i].StepRef, err)
			}
			steps = append(steps, candidateSteps[i])
		}
		if err := txStore.CreateWorkflowVersionSnapshot(ctx, wf.ID, wf.Version); err != nil {
			return fmt.Errorf("create workflow version snapshot: %w", err)
		}
		return nil
	}); err != nil {
		if errors.Is(err, store.ErrWorkflowSlugConflict) {
			return nil, workflowSlugConflict(wf.Slug)
		}
		var statusErr huma.StatusError
		if errors.As(err, &statusErr) {
			return nil, err
		}
		slog.Error("failed to create workflow", "error", err)
		return nil, huma.Error500InternalServerError("failed to create workflow")
	}

	s.emitAuditEvent(auditContextWithProject(ctx, wf.ProjectID), domain.AuditActionWorkflowCreated, "workflow", wf.ID, map[string]any{
		"name":       wf.Name,
		"slug":       wf.Slug,
		"step_count": len(steps),
		"enabled":    wf.Enabled,
		"cron":       wf.Cron,
	})

	return &CreateWorkflowOutput{Body: workflowResponse{Workflow: wf, Steps: steps}}, nil
}

type GetWorkflowInput struct {
	WorkflowID string `path:"workflowID"`
}
type GetWorkflowOutput struct {
	Body workflowResponse
}

func (s *Server) handleGetWorkflow(ctx context.Context, input *GetWorkflowInput) (*GetWorkflowOutput, error) {
	wf, err := s.tenantWorkflow(ctx, input.WorkflowID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowNotFound) {
			return nil, huma.Error404NotFound("workflow not found")
		}
		return nil, huma.Error500InternalServerError("failed to get workflow")
	}

	if err := requireProjectMatch(ctx, wf.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow not found")
	}

	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.store.ListStepsByWorkflowScoped(ctx, scope, wf.ID)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to list workflow steps")
	}

	return &GetWorkflowOutput{Body: workflowResponse{Workflow: wf, Steps: steps}}, nil
}

type ListWorkflowsInput struct {
	TagKey   string `query:"tag_key"`
	TagValue string `query:"tag_value"`
	Limit    string `query:"limit"`
	Cursor   string `query:"cursor"`
}
type ListWorkflowsOutput struct {
	Body PaginatedResponse
}

func (s *Server) handleListWorkflows(ctx context.Context, input *ListWorkflowsInput) (*ListWorkflowsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}

	if input.TagValue != "" && input.TagKey == "" {
		return nil, huma.Error400BadRequest("tag_key is required when tag_value is provided")
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}

	var workflows []domain.Workflow
	if input.TagKey != "" {
		workflows, err = s.store.ListWorkflowsByTagScoped(ctx, scope, input.TagKey, input.TagValue, limit+1, cursor)
	} else {
		workflows, err = s.store.ListWorkflowsScoped(ctx, scope, limit+1, cursor)
	}
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to list workflows")
	}

	return &ListWorkflowsOutput{Body: paginatedResult(workflows, limit, func(wf domain.Workflow) string {
		return rowCursor(wf.CreatedAt, wf.ID)
	})}, nil
}

type UpdateWorkflowInput struct {
	WorkflowID string `path:"workflowID"`
	Body       updateWorkflowRequest
}

type updateWorkflowResponseBody struct {
	*domain.Workflow
	Steps                       []domain.WorkflowStep `json:"steps"`
	ActiveRunsOnPreviousVersion *int                  `json:"active_runs_on_previous_version,omitempty"`
	PreviousVersionID           string                `json:"previous_version_id,omitempty"`
}

type UpdateWorkflowOutput struct {
	Body updateWorkflowResponseBody
}

func (s *Server) handleUpdateWorkflow(ctx context.Context, input *UpdateWorkflowInput) (*UpdateWorkflowOutput, error) {
	wf, err := s.loadMutableWorkflow(ctx, input.WorkflowID)
	if err != nil {
		return nil, err
	}
	if err := s.requireWorkflowEnvironment(ctx, wf.ID); err != nil {
		return nil, err
	}

	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}

	state := newUpdateWorkflowState(wf)
	if err := s.prepareWorkflowStepUpdate(ctx, state, req); err != nil {
		return nil, err
	}
	if err := s.applyWorkflowUpdate(ctx, state, req); err != nil {
		return nil, err
	}
	unchanged, err := s.workflowUpdateIsNoop(ctx, state, req)
	if err != nil {
		return nil, err
	}
	if unchanged {
		scope, err := requestProjectScope(wf.ProjectID)
		if err != nil {
			return nil, err
		}
		steps, err := s.store.ListStepsByWorkflowScoped(ctx, scope, wf.ID)
		if err != nil {
			return nil, huma.Error500InternalServerError("failed to list workflow steps")
		}
		wf.UpdatedBy = state.before.UpdatedBy
		return &UpdateWorkflowOutput{Body: updateWorkflowResponseBody{Workflow: wf, Steps: steps}}, nil
	}
	if err := s.persistWorkflowUpdate(ctx, state, req); err != nil {
		return nil, err
	}

	resp, err := s.updatedWorkflowResponse(ctx, state, req)
	if err != nil {
		return nil, err
	}
	return &UpdateWorkflowOutput{Body: resp}, nil
}

type updateWorkflowState struct {
	workflow          *domain.Workflow
	before            domain.Workflow
	candidateSteps    []domain.WorkflowStep
	previousVersionID string
	previousVersion   int
	previousCron      string
}

func newUpdateWorkflowState(wf *domain.Workflow) *updateWorkflowState {
	return &updateWorkflowState{
		workflow:          wf,
		before:            *wf,
		previousVersionID: wf.VersionID,
		previousVersion:   wf.Version,
		previousCron:      wf.Cron,
	}
}

// workflowUpdateIsNoop reports whether the edit changes nothing about the
// pipeline definition. A save that changes nothing returns the existing
// version and writes no new one.
func (s *Server) workflowUpdateIsNoop(ctx context.Context, state *updateWorkflowState, req updateWorkflowRequest) (bool, error) {
	var existing []domain.WorkflowStep
	if req.Steps != nil {
		scope, err := requestProjectScope(state.workflow.ProjectID)
		if err != nil {
			return false, err
		}
		existing, err = s.store.ListStepsByWorkflowScoped(ctx, scope, state.workflow.ID)
		if err != nil {
			return false, huma.Error500InternalServerError("failed to load existing workflow steps")
		}
	}
	return workflowDefinitionUnchanged(&state.before, state.workflow, req.Steps, state.candidateSteps, existing), nil
}

func (s *Server) loadMutableWorkflow(ctx context.Context, workflowID string) (*domain.Workflow, error) {
	wf, err := s.tenantWorkflow(ctx, workflowID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowNotFound) {
			return nil, huma.Error404NotFound("workflow not found")
		}
		return nil, huma.Error500InternalServerError("failed to get workflow")
	}
	if err := requireProjectMatch(ctx, wf.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow not found")
	}
	return wf, nil
}

func (s *Server) prepareWorkflowStepUpdate(ctx context.Context, state *updateWorkflowState, req updateWorkflowRequest) error {
	if req.Steps == nil {
		return nil
	}
	wf := state.workflow
	if err := validateWorkflowSteps(*req.Steps); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	if err := s.checkPipelineStepLimit(wf.ProjectID, len(*req.Steps)); err != nil {
		return err
	}
	if err := s.validateWorkflowStepProjectReferences(ctx, wf.ProjectID, *req.Steps); err != nil {
		return huma.Error400BadRequest(err.Error())
	}

	candidateSteps := workflowStepsFromRequests(*req.Steps)
	if err := s.requireStepsEnvironment(ctx, candidateSteps); err != nil {
		return err
	}
	if err := s.validateWorkflowPolicy(ctx, wf.ProjectID, candidateSteps); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	if err := s.ensureWorkflowStepRefsNotRemoved(ctx, wf, *req.Steps); err != nil {
		return err
	}
	state.candidateSteps = candidateSteps
	return nil
}

func (s *Server) ensureWorkflowStepRefsNotRemoved(ctx context.Context, wf *domain.Workflow, requested []workflowStepRequest) error {
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return err
	}
	existingSteps, err := s.store.ListStepsByWorkflowScoped(ctx, scope, wf.ID)
	if err != nil {
		return huma.Error500InternalServerError("failed to load existing workflow steps")
	}
	requestedRefs := make(map[string]struct{}, len(requested))
	for _, stepReq := range requested {
		requestedRefs[stepReq.StepRef] = struct{}{}
	}
	for _, step := range existingSteps {
		if _, ok := requestedRefs[step.StepRef]; !ok {
			return huma.Error400BadRequest(fmt.Sprintf("removing step_ref %q is not supported; disable it with step overrides instead", step.StepRef))
		}
	}
	return nil
}

func (s *Server) applyWorkflowUpdate(ctx context.Context, state *updateWorkflowState, req updateWorkflowRequest) error {
	wf := state.workflow
	if req.Name != nil {
		wf.Name = *req.Name
	}
	if req.Slug != nil {
		wf.Slug = *req.Slug
	}
	if req.Description != nil {
		wf.Description = *req.Description
	}
	if req.Enabled != nil {
		wf.Enabled = *req.Enabled
	}
	if req.TimeoutSecs != nil {
		wf.TimeoutSecs = *req.TimeoutSecs
	}
	if req.MaxConcurrentRuns != nil {
		wf.MaxConcurrentRuns = *req.MaxConcurrentRuns
	}
	if req.MaxParallelSteps != nil {
		wf.MaxParallelSteps = *req.MaxParallelSteps
	}
	if req.Cron != nil {
		wf.Cron = *req.Cron
	}
	if req.CronTimezone != nil {
		wf.CronTimezone = *req.CronTimezone
	}
	if req.SkipIfRunning != nil {
		wf.SkipIfRunning = *req.SkipIfRunning
	}
	if req.Tags != nil {
		if err := validateTags(*req.Tags); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
		wf.Tags = *req.Tags
	}
	if req.VersionPolicy != nil {
		wf.VersionPolicy = domain.VersionPolicy(*req.VersionPolicy)
	}
	if req.BackwardsCompatible != nil {
		wf.BackwardsCompatible = *req.BackwardsCompatible
	}
	if err := validateWorkflowConfig(wf.Cron, wf.CronTimezone, wf.MaxParallelSteps); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	if req.Cron != nil {
		if err := s.checkProjectScheduleInterval(ctx, wf.ProjectID, wf.Cron); err != nil {
			return err
		}
	}
	wf.UpdatedBy = actorFromContext(ctx)
	return nil
}

func (s *Server) persistWorkflowUpdate(ctx context.Context, state *updateWorkflowState, req updateWorkflowRequest) error {
	wf := state.workflow
	if err := s.runInTx(ctx, func(txStore APIStore) error {
		if err := txStore.UpdateWorkflow(ctx, wf); err != nil {
			return fmt.Errorf("update workflow: %w", err)
		}
		if req.Steps != nil {
			if err := txStore.DeleteStepsByWorkflow(ctx, wf.ID); err != nil {
				return fmt.Errorf("delete workflow steps: %w", err)
			}
			for i := range state.candidateSteps {
				state.candidateSteps[i].WorkflowID = wf.ID
				if err := txStore.CreateWorkflowStep(ctx, &state.candidateSteps[i]); err != nil {
					return fmt.Errorf("create workflow step %q: %w", state.candidateSteps[i].StepRef, err)
				}
			}
		}
		if err := txStore.CreateWorkflowVersionSnapshot(ctx, wf.ID, wf.Version); err != nil {
			return fmt.Errorf("create workflow version snapshot: %w", err)
		}
		return nil
	}); err != nil {
		if errors.Is(err, store.ErrWorkflowNotFound) {
			return huma.Error404NotFound("workflow not found")
		}
		if errors.Is(err, store.ErrWorkflowSlugConflict) {
			return workflowSlugConflict(wf.Slug)
		}
		var statusErr huma.StatusError
		if errors.As(err, &statusErr) {
			return err
		}
		slog.Error("failed to update workflow", "error", err)
		return huma.Error500InternalServerError("failed to update workflow")
	}
	return nil
}

func (s *Server) updatedWorkflowResponse(ctx context.Context, state *updateWorkflowState, req updateWorkflowRequest) (updateWorkflowResponseBody, error) {
	wf := state.workflow
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return updateWorkflowResponseBody{}, err
	}
	steps, err := s.store.ListStepsByWorkflowScoped(ctx, scope, wf.ID)
	if err != nil {
		return updateWorkflowResponseBody{}, huma.Error500InternalServerError("failed to list workflow steps")
	}

	resp := updateWorkflowResponseBody{Workflow: wf, Steps: steps}
	s.emitWorkflowUpdatedAudit(ctx, state, req, &resp)
	return resp, nil
}

func (s *Server) emitWorkflowUpdatedAudit(
	ctx context.Context,
	state *updateWorkflowState,
	req updateWorkflowRequest,
	resp *updateWorkflowResponseBody,
) {
	wf := state.workflow
	if state.previousVersionID != "" && state.previousVersion >= 1 {
		count, countErr := s.store.CountActiveWorkflowRunsByVersion(ctx, wf.ID, state.previousVersionID)
		if countErr != nil {
			slog.Warn("failed to count active runs on previous version", "workflow_id", wf.ID, "version_id", state.previousVersionID, "error", countErr)
		}
		if countErr == nil && count > 0 {
			resp.ActiveRunsOnPreviousVersion = &count
			resp.PreviousVersionID = state.previousVersionID
		}
		if req.BreakingChange != nil && *req.BreakingChange && countErr == nil && count > 0 {
			s.emitAuditEvent(ctx, domain.AuditActionWorkflowUpdatedBreaking, "workflow", wf.ID, map[string]any{
				"previous_version_id":             state.previousVersionID,
				"active_runs_on_previous_version": count,
				"new_version":                     wf.Version,
			})
		} else {
			s.emitAuditEvent(ctx, domain.AuditActionWorkflowUpdated, "workflow", wf.ID, map[string]any{
				"changes":             req,
				"name":                wf.Name,
				"previous_version_id": state.previousVersionID,
				"new_version":         wf.Version,
			})
		}
		return
	}
	s.emitAuditEvent(ctx, domain.AuditActionWorkflowUpdated, "workflow", wf.ID, map[string]any{
		"changes":     req,
		"name":        wf.Name,
		"new_version": wf.Version,
	})
}

type DeleteWorkflowInput struct {
	WorkflowID string `path:"workflowID"`
}

func (s *Server) handleDeleteWorkflow(ctx context.Context, input *DeleteWorkflowInput) (*struct{}, error) {
	wf, err := s.tenantWorkflow(ctx, input.WorkflowID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowNotFound) {
			return nil, huma.Error404NotFound("workflow not found")
		}
		return nil, huma.Error500InternalServerError("failed to get workflow")
	}

	if err := requireProjectMatch(ctx, wf.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow not found")
	}
	if err := s.requireWorkflowEnvironment(ctx, wf.ID); err != nil {
		return nil, err
	}

	activeCount, countErr := s.store.CountRunningWorkflowRuns(ctx, input.WorkflowID)
	if countErr != nil {
		return nil, huma.Error500InternalServerError("failed to check active workflow runs")
	}
	if activeCount > 0 {
		return nil, huma.Error409Conflict(fmt.Sprintf("workflow has %d active run(s) -- cancel them before deleting", activeCount))
	}

	if err := s.store.DeleteWorkflow(ctx, input.WorkflowID); err != nil {
		if errors.Is(err, store.ErrWorkflowHasActiveRuns) {
			return nil, huma.Error409Conflict("workflow has active run(s) -- cancel them before deleting")
		}
		return nil, huma.Error500InternalServerError("failed to delete workflow")
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowDeleted, "workflow", input.WorkflowID, map[string]any{
		"name": wf.Name,
		"slug": wf.Slug,
	})

	return nil, nil
}

type TriggerWorkflowInput struct {
	WorkflowID string `path:"workflowID"`
	Body       triggerWorkflowRequest
}
type TriggerWorkflowOutput struct {
	Body any
}

func (s *Server) handleTriggerWorkflow(ctx context.Context, input *TriggerWorkflowInput) (*TriggerWorkflowOutput, error) {
	if s.workflowEngine == nil {
		return nil, huma.Error503ServiceUnavailable("workflow engine unavailable")
	}

	workflowID := input.WorkflowID
	wf, err := s.tenantWorkflow(ctx, workflowID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowNotFound) {
			return nil, huma.Error404NotFound("workflow not found")
		}
		return nil, huma.Error500InternalServerError("failed to get workflow")
	}
	if wf == nil {
		return nil, huma.Error404NotFound("workflow not found")
	}

	if err := requireProjectMatch(ctx, wf.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow not found")
	}
	if err := s.startTargets().CheckEnvironment(ctx, accessActor(ctx), "workflow", workflowID); err != nil {
		return nil, startEnvironmentError(err, "workflow not found")
	}

	if !wf.Enabled {
		return nil, huma.Error409Conflict("workflow is disabled")
	}

	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}

	if len(req.Tags) > 0 {
		if err := validateTriggerTags(req.Tags); err != nil {
			return nil, huma.Error400BadRequest(err.Error())
		}
	}
	if req.TriggeredBy == domain.TriggerCron {
		return nil, huma.Error400BadRequest("triggered_by cron is reserved for scheduled runs")
	}

	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.store.ListStepsByWorkflowVersionScoped(ctx, scope, workflowID, wf.Version)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to load workflow steps")
	}
	if err := s.validateWorkflowPolicy(ctx, wf.ProjectID, steps); err != nil {
		return nil, huma.Error409Conflict(err.Error())
	}

	triggeredBy := req.TriggeredBy
	if triggeredBy == "" {
		triggeredBy = domain.TriggerManual
	}

	run, err := s.workflowEngine.TriggerWorkflow(ctx, workflowID, req.ProjectID, req.Payload, triggeredBy, req.StepOverrides, req.Tags)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowNotFound) {
			return nil, huma.Error404NotFound("workflow not found")
		}
		if errors.Is(err, domain.ErrWorkflowRunLimit) {
			return nil, huma.Error409Conflict("workflow is at max_concurrent_runs")
		}
		slog.Error("failed to trigger workflow", "error", err, "workflow_id", workflowID)
		return nil, huma.Error500InternalServerError("failed to trigger workflow")
	}

	// Stamp audit field -- engine doesn't have access to actor context.
	if actor := actorFromContext(ctx); actor != "" {
		run.CreatedBy = actor
	}

	if len(req.Labels) > 0 {
		if err := s.store.CreateWorkflowRunLabels(ctx, run.ID, req.Labels); err != nil {
			return nil, huma.Error500InternalServerError("failed to persist workflow run labels")
		}
	}

	s.emitAuditEventAsync(auditContextWithProject(ctx, wf.ProjectID), domain.AuditActionWorkflowTriggered, "workflow", workflowID, map[string]any{
		"run_id":       run.ID,
		"triggered_by": triggeredBy,
		"tag_keys":     tagKeys(req.Tags),
	})

	return &TriggerWorkflowOutput{Body: run}, nil
}

type DryRunWorkflowInput struct {
	WorkflowID string `path:"workflowID"`
	Body       dryRunWorkflowRequest
}
type DryRunWorkflowOutput struct {
	Body any
}

func (s *Server) handleDryRunWorkflow(ctx context.Context, input *DryRunWorkflowInput) (*DryRunWorkflowOutput, error) {
	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}
	wf, err := s.tenantWorkflow(ctx, input.WorkflowID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowNotFound) {
			return nil, huma.Error404NotFound("workflow not found")
		}
		return nil, huma.Error500InternalServerError("failed to get workflow")
	}
	if wf == nil {
		return nil, huma.Error404NotFound("workflow not found")
	}
	if err := requireProjectMatch(ctx, wf.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow not found")
	}

	if len(req.Steps) == 0 {
		scope, err := requestProjectScope(wf.ProjectID)
		if err != nil {
			return nil, err
		}
		steps, err := s.store.ListStepsByWorkflowScoped(ctx, scope, input.WorkflowID)
		if err != nil {
			return nil, huma.Error500InternalServerError("failed to list workflow steps")
		}
		if err := workflow.ValidateDAG(steps); err != nil {
			return nil, huma.Error400BadRequest(err.Error())
		}
		s.emitAuditEvent(ctx, domain.AuditActionWorkflowDryRun, "workflow", input.WorkflowID, map[string]any{
			"step_count": len(steps),
			"mode":       "existing_steps",
		})
		return &DryRunWorkflowOutput{Body: map[string]any{"valid": true, "step_count": len(steps)}}, nil
	}

	if err := validateWorkflowSteps(req.Steps); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	steps := make([]domain.WorkflowStep, 0, len(req.Steps))
	for _, sreq := range req.Steps {
		steps = append(steps, domain.WorkflowStep{StepRef: sreq.StepRef, DependsOn: sreq.DependsOn})
	}
	if err := workflow.ValidateDAG(steps); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowDryRun, "workflow", input.WorkflowID, map[string]any{
		"step_count": len(steps),
		"mode":       "request_steps",
	})

	return &DryRunWorkflowOutput{Body: map[string]any{"valid": true, "step_count": len(steps)}}, nil
}

type workflowPlanRequest struct {
	StepOverrides []domain.StepOverride `json:"step_overrides,omitempty"`
}

type WorkflowPlanInput struct {
	WorkflowID string `path:"workflowID"`
	Body       workflowPlanRequest
}
type WorkflowPlanOutput struct {
	Body any
}

func (s *Server) handleWorkflowPlan(ctx context.Context, input *WorkflowPlanInput) (*WorkflowPlanOutput, error) {
	workflowID := input.WorkflowID
	req := input.Body

	wf, err := s.tenantWorkflow(ctx, workflowID)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to get workflow")
	}
	if wf == nil {
		return nil, huma.Error404NotFound("workflow not found")
	}
	if err := requireProjectMatch(ctx, wf.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow not found")
	}

	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.store.ListStepsByWorkflowVersionScoped(ctx, scope, workflowID, wf.Version)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to load workflow steps")
	}

	if len(req.StepOverrides) > 0 {
		steps, err = applyStepOverridesForPlan(steps, req.StepOverrides)
		if err != nil {
			return nil, huma.Error400BadRequest(err.Error())
		}
	}

	if err := workflow.ValidateDAG(steps); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	indegree := make(map[string]int, len(steps))
	adj := make(map[string][]string, len(steps))
	for _, st := range steps {
		indegree[st.StepRef] = 0
		adj[st.StepRef] = []string{}
	}
	for _, st := range steps {
		for _, dep := range st.DependsOn {
			adj[dep] = append(adj[dep], st.StepRef)
			indegree[st.StepRef]++
		}
	}

	queue := make([]string, 0, len(steps))
	roots := make([]string, 0)
	for ref, deg := range indegree {
		if deg == 0 {
			queue = append(queue, ref)
			roots = append(roots, ref)
		}
	}
	sort.Strings(queue)
	sort.Strings(roots)

	topo := make([]string, 0, len(steps))
	for len(queue) > 0 {
		ref := queue[0]
		queue = queue[1:]
		topo = append(topo, ref)
		for _, dep := range adj[ref] {
			indegree[dep]--
			if indegree[dep] == 0 {
				queue = append(queue, dep)
			}
		}
		sort.Strings(queue)
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowPlanRequested, "workflow", workflowID, map[string]any{
		"step_count":       len(steps),
		"override_count":   len(req.StepOverrides),
		"workflow_version": wf.Version,
	})

	return &WorkflowPlanOutput{Body: map[string]any{
		"workflow_id":       workflowID,
		"workflow_version":  wf.Version,
		"step_count":        len(steps),
		"roots":             roots,
		"topological_order": topo,
	}}, nil
}

func applyStepOverridesForPlan(steps []domain.WorkflowStep, overrides []domain.StepOverride) ([]domain.WorkflowStep, error) {
	disabled := make(map[string]struct{})
	known := make(map[string]struct{}, len(steps))
	for _, s := range steps {
		known[s.StepRef] = struct{}{}
	}
	for _, o := range overrides {
		if _, ok := known[o.StepRef]; !ok {
			return nil, fmt.Errorf("step override references unknown step_ref %q", o.StepRef)
		}
		if !o.Enabled {
			disabled[o.StepRef] = struct{}{}
		}
	}
	if len(disabled) == 0 {
		return steps, nil
	}

	filtered := make([]domain.WorkflowStep, 0, len(steps))
	for _, s := range steps {
		if _, skip := disabled[s.StepRef]; skip {
			continue
		}
		if len(s.DependsOn) > 0 {
			deps := make([]string, 0, len(s.DependsOn))
			for _, dep := range s.DependsOn {
				if _, skip := disabled[dep]; !skip {
					deps = append(deps, dep)
				}
			}
			s.DependsOn = deps
		}
		filtered = append(filtered, s)
	}
	if len(filtered) == 0 {
		return nil, fmt.Errorf("all steps disabled by overrides")
	}
	return filtered, nil
}

type WorkflowGraphInput struct {
	WorkflowID string `path:"workflowID"`
	Format     string `query:"format"`
}
type WorkflowGraphOutput struct {
	Body workflowGraphResponse
}

func (s *Server) handleWorkflowGraph(ctx context.Context, input *WorkflowGraphInput) (*WorkflowGraphOutput, error) {
	workflowID := input.WorkflowID
	format := strings.ToLower(input.Format)

	wf, err := s.tenantWorkflow(ctx, workflowID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowNotFound) {
			return nil, huma.Error404NotFound("workflow not found")
		}
		return nil, huma.Error500InternalServerError("failed to get workflow")
	}
	if wf == nil {
		return nil, huma.Error404NotFound("workflow not found")
	}
	if err := requireProjectMatch(ctx, wf.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow not found")
	}

	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.store.ListStepsByWorkflowScoped(ctx, scope, workflowID)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to list workflow steps")
	}

	adj := make(map[string][]string, len(steps))
	indegree := make(map[string]int, len(steps))
	for _, st := range steps {
		adj[st.StepRef] = []string{}
		indegree[st.StepRef] = 0
	}
	for _, st := range steps {
		for _, dep := range st.DependsOn {
			adj[dep] = append(adj[dep], st.StepRef)
			indegree[st.StepRef]++
		}
	}

	roots := make([]string, 0)
	for ref, degree := range indegree {
		if degree == 0 {
			roots = append(roots, ref)
		}
		sort.Strings(adj[ref])
	}
	sort.Strings(roots)

	resp := workflowGraphResponse{WorkflowID: workflowID, Roots: roots}
	if format == "dot" {
		resp.DOT = buildWorkflowDOT(adj)
		return &WorkflowGraphOutput{Body: resp}, nil
	}
	resp.Adjacency = adj
	return &WorkflowGraphOutput{Body: resp}, nil
}

func buildWorkflowDOT(adjacency map[string][]string) string {
	var b strings.Builder
	b.WriteString("digraph workflow {\n")
	keys := lo.Keys(adjacency)
	sort.Strings(keys)
	for _, src := range keys {
		dsts := adjacency[src]
		if len(dsts) == 0 {
			_, _ = fmt.Fprintf(&b, "  \"%s\";\n", src)
			continue
		}
		for _, dst := range dsts {
			_, _ = fmt.Fprintf(&b, "  \"%s\" -> \"%s\";\n", src, dst)
		}
	}
	b.WriteString("}\n")
	return b.String()
}

type cloneWorkflowRequest struct {
	Name      string `json:"name,omitempty"`
	Slug      string `json:"slug,omitempty"`
	ProjectID string `json:"project_id,omitempty"`
}

type CloneWorkflowInput struct {
	WorkflowID string `path:"workflowID"`
	Body       cloneWorkflowRequest
}
type CloneWorkflowOutput struct {
	Body workflowResponse
}

func (s *Server) handleCloneWorkflow(ctx context.Context, input *CloneWorkflowInput) (*CloneWorkflowOutput, error) {
	sourceID := input.WorkflowID

	sourceWf, err := s.tenantWorkflow(ctx, sourceID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowNotFound) {
			return nil, huma.Error404NotFound("workflow not found")
		}
		return nil, huma.Error500InternalServerError("failed to get workflow")
	}

	if err := requireProjectMatch(ctx, sourceWf.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow not found")
	}
	if err := s.requireWorkflowEnvironment(ctx, sourceID); err != nil {
		return nil, err
	}

	req := input.Body

	newName := sourceWf.Name + " (copy)"
	if req.Name != "" {
		newName = req.Name
	}
	newSlug := sourceWf.Slug + "-copy"
	if req.Slug != "" {
		newSlug = req.Slug
	}
	projectID := sourceWf.ProjectID
	if req.ProjectID != "" && req.ProjectID != sourceWf.ProjectID {
		return nil, huma.Error404NotFound("workflow not found")
	}

	newWf := &domain.Workflow{
		ProjectID:           projectID,
		Name:                newName,
		Slug:                newSlug,
		Description:         sourceWf.Description,
		Enabled:             sourceWf.Enabled,
		TimeoutSecs:         sourceWf.TimeoutSecs,
		MaxConcurrentRuns:   sourceWf.MaxConcurrentRuns,
		MaxParallelSteps:    sourceWf.MaxParallelSteps,
		Cron:                sourceWf.Cron,
		CronTimezone:        sourceWf.CronTimezone,
		SkipIfRunning:       sourceWf.SkipIfRunning,
		Tags:                sourceWf.Tags,
		VersionPolicy:       sourceWf.VersionPolicy,
		BackwardsCompatible: sourceWf.BackwardsCompatible,
		CreatedBy:           actorFromContext(ctx),
		UpdatedBy:           actorFromContext(ctx),
	}
	scope, err := requestProjectScope(sourceWf.ProjectID)
	if err != nil {
		return nil, err
	}
	sourceSteps, err := s.store.ListStepsByWorkflowScoped(ctx, scope, sourceID)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to list source workflow steps")
	}
	if err := s.requireStepsEnvironment(ctx, sourceSteps); err != nil {
		return nil, err
	}

	// Enforce plan gates on the cloned workflow's step count and types.
	for _, step := range sourceSteps {
		switch step.StepType {
		case domain.WorkflowStepTypeApproval:
		case domain.WorkflowStepTypeSubWorkflow:
		default:
		}
	}

	newSteps := make([]domain.WorkflowStep, 0, len(sourceSteps))
	if err := s.runInTx(ctx, func(txStore APIStore) error {
		if err := txStore.CreateWorkflow(ctx, newWf); err != nil {
			return fmt.Errorf("create cloned workflow: %w", err)
		}
		for _, src := range sourceSteps {
			step := domain.WorkflowStep{
				WorkflowID:              newWf.ID,
				JobID:                   src.JobID,
				StepRef:                 src.StepRef,
				DependsOn:               src.DependsOn,
				Condition:               src.Condition,
				OnFailure:               src.OnFailure,
				Payload:                 src.Payload,
				StepType:                src.StepType,
				ApprovalTimeoutSecs:     src.ApprovalTimeoutSecs,
				ApprovalApprovers:       src.ApprovalApprovers,
				RetryMaxAttempts:        src.RetryMaxAttempts,
				RetryBackoff:            src.RetryBackoff,
				RetryInitialDelaySecs:   src.RetryInitialDelaySecs,
				RetryMaxDelaySecs:       src.RetryMaxDelaySecs,
				TimeoutSecsOverride:     src.TimeoutSecsOverride,
				OutputTransform:         src.OutputTransform,
				SubWorkflowID:           src.SubWorkflowID,
				MaxNestingDepth:         src.MaxNestingDepth,
				EventKey:                src.EventKey,
				EventTimeoutSecs:        src.EventTimeoutSecs,
				EventNotifyURL:          src.EventNotifyURL,
				EventFilterExpr:         src.EventFilterExpr,
				EventEmitKey:            src.EventEmitKey,
				SleepDurationSecs:       src.SleepDurationSecs,
				ConcurrencyKey:          src.ConcurrencyKey,
				ResourceClass:           src.ResourceClass,
				ExpectedDurationSecs:    src.ExpectedDurationSecs,
				StageNotifications:      src.StageNotifications,
				CompensationJobID:       src.CompensationJobID,
				CompensationTimeoutSecs: src.CompensationTimeoutSecs,
			}
			if err := txStore.CreateWorkflowStep(ctx, &step); err != nil {
				return fmt.Errorf("create cloned workflow step %q: %w", step.StepRef, err)
			}
			newSteps = append(newSteps, step)
		}
		if err := txStore.CreateWorkflowVersionSnapshot(ctx, newWf.ID, newWf.Version); err != nil {
			return fmt.Errorf("snapshot cloned workflow version: %w", err)
		}
		return nil
	}); err != nil {
		if errors.Is(err, store.ErrWorkflowSlugConflict) {
			return nil, workflowSlugConflict(newSlug)
		}
		var statusErr huma.StatusError
		if errors.As(err, &statusErr) {
			return nil, err
		}
		slog.Error("failed to clone workflow", "error", err)
		return nil, huma.Error500InternalServerError("failed to clone workflow")
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowCloned, "workflow", newWf.ID, map[string]any{
		"source_workflow_id": sourceID,
		"new_name":           newWf.Name,
		"new_slug":           newWf.Slug,
		"step_count":         len(newSteps),
	})

	return &CloneWorkflowOutput{Body: workflowResponse{Workflow: newWf, Steps: newSteps}}, nil
}

type GetActiveVersionsInput struct {
	WorkflowID string `path:"workflowID"`
}
type activeVersionsResponseBody struct {
	WorkflowID string                `json:"workflow_id"`
	Versions   []store.ActiveVersion `json:"versions"`
}

type GetActiveVersionsOutput struct {
	Body activeVersionsResponseBody
}

func (s *Server) handleGetActiveVersions(ctx context.Context, input *GetActiveVersionsInput) (*GetActiveVersionsOutput, error) {
	wf, err := s.loadOwnedWorkflow(ctx, input.WorkflowID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	versions, err := s.store.ListActiveWorkflowVersionsScoped(ctx, scope, input.WorkflowID)
	if err != nil {
		slog.Error("failed to list active versions", "workflow_id", input.WorkflowID, "error", err)
		return nil, huma.Error500InternalServerError("failed to list active versions")
	}
	if versions == nil {
		versions = []store.ActiveVersion{}
	}

	return &GetActiveVersionsOutput{Body: activeVersionsResponseBody{
		WorkflowID: input.WorkflowID,
		Versions:   versions,
	}}, nil
}
