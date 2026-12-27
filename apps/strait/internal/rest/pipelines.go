package rest

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

type pipelineStepRequest struct {
	JobID                 string                    `json:"job_id,omitempty"`
	StepRef               string                    `json:"step_ref" validate:"required"`
	DependsOn             []string                  `json:"depends_on,omitempty"`
	Condition             json.RawMessage           `json:"condition,omitempty"`
	OnFailure             domain.FailurePolicy      `json:"on_failure,omitempty"`
	Payload               json.RawMessage           `json:"payload,omitempty"`
	StepType              domain.PipelineStepType   `json:"step_type,omitempty"`
	ApprovalTimeoutSecs   int                       `json:"approval_timeout_secs,omitempty"`
	ApprovalApprovers     []string                  `json:"approval_approvers,omitempty"`
	RetryMaxAttempts      int                       `json:"retry_max_attempts,omitempty" minimum:"0" maximum:"100" doc:"Attempts each run of the step may make. 0 or absent keeps the job's max_attempts."`
	RetryBackoff          domain.RetryBackoffPolicy `json:"retry_backoff,omitempty" doc:"How the delay between retries grows. When the step sets no delay setting, its runs retry as the job does."`
	RetryInitialDelaySecs int                       `json:"retry_initial_delay_secs,omitempty"`
	RetryMaxDelaySecs     int                       `json:"retry_max_delay_secs,omitempty"`
	TimeoutSecsOverride   int                       `json:"timeout_secs_override,omitempty"`
	OutputTransform       string                    `json:"output_transform,omitempty"`
	SubPipelineID         string                    `json:"sub_pipeline_id,omitempty"`
	MaxNestingDepth       int                       `json:"max_nesting_depth,omitempty"`
	EventKey              string                    `json:"event_key,omitempty"`
	EventTimeoutSecs      int                       `json:"event_timeout_secs,omitempty"`
	EventNotifyURL        string                    `json:"event_notify_url,omitempty"`
	EventFilterExpr       json.RawMessage           `json:"event_filter_expr,omitempty" doc:"For a wait_for_event step: only an event whose payload matches resolves it."`
	EventEmitKey          string                    `json:"event_emit_key,omitempty"`
	SleepDurationSecs     int                       `json:"sleep_duration_secs,omitempty"`
	ConcurrencyKey        string                    `json:"concurrency_key,omitempty"`
	ResourceClass         string                    `json:"resource_class,omitempty"`
	// The cost gate of a job step. The engine reads these three: see holdAtCostGate in internal/pipelines.
	CostGateThresholdMicrousd int64           `json:"cost_gate_threshold_microusd,omitempty" minimum:"0" doc:"For a job step: when the estimated cost of its job, in millionths of a US dollar, is over this, the step waits for an approval before its job starts. 0 or absent is no gate."`
	CostGateTimeoutSecs       int             `json:"cost_gate_timeout_secs,omitempty" minimum:"0" maximum:"2592000" doc:"Seconds the approval of the cost gate waits for an answer before cost_gate_default_action applies. 0 or absent is 3600. Needs cost_gate_threshold_microusd."`
	CostGateDefaultAction     string          `json:"cost_gate_default_action,omitempty" enum:"approve,reject" doc:"What the cost gate does when nobody answers in time: approve starts the job, reject fails the step. Absent is reject. Needs cost_gate_threshold_microusd."`
	ExpectedDurationSecs      int             `json:"expected_duration_secs,omitempty"`
	StageNotifications        json.RawMessage `json:"stage_notifications,omitempty"`
	CompensationJobID         string          `json:"undo_job_id,omitempty"`
	CompensationTimeoutSecs   int             `json:"undo_timeout_secs,omitempty"`
}

type createPipelineRequest struct {
	ProjectID         string                `json:"project_id" required:"false" validate:"required" doc:"The project of the caller when it is left out"`
	Name              string                `json:"name" validate:"required,max=255"`
	Slug              string                `json:"slug" validate:"required,max=255" doc:"Starts with a letter or a digit and holds only letters, digits, dots, underscores and hyphens. At most 255 characters."`
	Description       string                `json:"description,omitempty" validate:"max=2000"`
	Tags              map[string]string     `json:"tags,omitempty"`
	Enabled           *bool                 `json:"enabled,omitempty"`
	TimeoutSecs       int                   `json:"timeout_secs,omitempty"`
	MaxConcurrentRuns int                   `json:"max_concurrent_runs,omitempty"`
	MaxParallelSteps  int                   `json:"max_parallel_steps,omitempty"`
	UndoOnFailure     bool                  `json:"undo_on_failure,omitempty"`
	VersionPolicy     string                `json:"version_policy,omitempty" validate:"omitempty,oneof=pin latest minor" doc:"Has no effect today: a pipeline run always keeps the version it started with."`
	Steps             []pipelineStepRequest `json:"steps,omitempty"`
}

type updatePipelineRequest struct {
	Name                *string                `json:"name,omitempty"`
	Slug                *string                `json:"slug,omitempty"`
	Description         *string                `json:"description,omitempty"`
	Tags                *map[string]string     `json:"tags,omitempty"`
	Enabled             *bool                  `json:"enabled,omitempty"`
	TimeoutSecs         *int                   `json:"timeout_secs,omitempty"`
	MaxConcurrentRuns   *int                   `json:"max_concurrent_runs,omitempty"`
	MaxParallelSteps    *int                   `json:"max_parallel_steps,omitempty"`
	UndoOnFailure       *bool                  `json:"undo_on_failure,omitempty"`
	VersionPolicy       *string                `json:"version_policy,omitempty" validate:"omitempty,oneof=pin latest minor" doc:"Has no effect today: a pipeline run always keeps the version it started with."`
	BackwardsCompatible *bool                  `json:"backwards_compatible,omitempty"`
	Steps               *[]pipelineStepRequest `json:"steps,omitempty"`
	BreakingChange      *bool                  `json:"breaking_change,omitempty"`
}

type dryRunPipelineRequest struct {
	Steps []pipelineStepRequest `json:"steps" validate:"required"`
}

type pipelineGraphResponse struct {
	PipelineID string              `json:"pipeline_id"`
	Roots      []string            `json:"roots"`
	Adjacency  map[string][]string `json:"adjacency,omitempty"`
	DOT        string              `json:"dot,omitempty"`
}

type triggerPipelineRequest struct {
	ProjectID     string                `json:"project_id,omitempty"`
	Payload       json.RawMessage       `json:"payload,omitempty"`
	TriggeredBy   string                `json:"triggered_by,omitempty"`
	Labels        map[string]string     `json:"labels,omitempty"`
	Tags          map[string]string     `json:"tags,omitempty"`
	StepOverrides []domain.StepOverride `json:"step_overrides,omitempty"`
}

type pipelineResponse struct {
	*Pipeline

	Steps []PipelineStep `json:"steps"`
}

type CreatePipelineInput struct {
	// The handler validates the request fields directly at its start, so the
	// generic reflection pass skips the body.
	Body createPipelineRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}
type CreatePipelineOutput struct {
	Body pipelineResponse
}

func pipelineSlugConflict(slug string) error {
	return huma.Error409Conflict(fmt.Sprintf("pipeline with slug %q already exists", slug))
}

func (s *Server) handleCreatePipeline(ctx context.Context, input *CreatePipelineInput) (*CreatePipelineOutput, error) {
	wf, steps, err := s.createPipeline(ctx, input.Body)
	if err != nil {
		return nil, err
	}

	s.emitAuditEvent(auditContextWithProject(ctx, wf.ProjectID), domain.AuditActionPipelineCreated, fieldPipeline, wf.ID, pipelineCreatedDetails(wf, len(steps)))

	return &CreatePipelineOutput{Body: pipelineResponse{Pipeline: newPipeline(wf), Steps: newPipelineSteps(steps)}}, nil
}

func pipelineCreatedDetails(wf *domain.Pipeline, steps int) map[string]any {
	return map[string]any{
		fieldName:      wf.Name,
		fieldSlug:      wf.Slug,
		fieldStepCount: steps,
		fieldEnabled:   wf.Enabled,
	}
}

// createPipeline validates, admits and stores one pipeline with its steps.
func (s *Server) createPipeline(ctx context.Context, req createPipelineRequest) (*domain.Pipeline, []domain.PipelineStep, error) {
	wf, steps, err := s.preparePipeline(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	if err := s.pipelineStore().CreatePipeline(ctx, wf, steps...); err != nil {
		return nil, nil, pipelineWriteError(err, wf.Slug, "failed to create pipeline")
	}
	return wf, steps, nil
}

// preparePipeline validates a create request and returns the pipeline and the steps it asks for. It
// stores nothing.
//
//nolint:maintidx // Tenant checks of the new pipeline stay together.
func (s *Server) preparePipeline(ctx context.Context, req createPipelineRequest) (*domain.Pipeline, []domain.PipelineStep, error) {
	if err := validateCreatePipelineRequest(&req); err != nil {
		return nil, nil, err
	}
	if err := requireSlug(req.Slug); err != nil {
		return nil, nil, err
	}
	if err := requireProjectMatch(ctx, req.ProjectID); err != nil {
		return nil, nil, huma.Error404NotFound("pipeline not found")
	}

	if err := s.validatePipelineSteps(ctx, req.Steps); err != nil {
		return nil, nil, huma.Error400BadRequest(err.Error())
	}
	if err := s.checkPipelineStepLimit(req.ProjectID, len(req.Steps)); err != nil {
		return nil, nil, err
	}
	if err := s.validatePipelineStepProjectReferences(ctx, req.ProjectID, req.Steps); err != nil {
		return nil, nil, err
	}
	candidateSteps := pipelineStepsFromRequests(req.Steps)
	if err := s.requireStepsEnvironment(ctx, candidateSteps); err != nil {
		return nil, nil, err
	}
	if err := s.validatePipelinePolicy(ctx, req.ProjectID, candidateSteps); err != nil {
		return nil, nil, pipelinePolicyError(err, http.StatusBadRequest)
	}

	defaults := domain.NewPipelineDefaults()
	if len(req.Tags) > 0 {
		if err := validateTags(req.Tags); err != nil {
			return nil, nil, huma.Error400BadRequest(err.Error())
		}
	}

	wf := &domain.Pipeline{
		ProjectID:         req.ProjectID,
		Name:              req.Name,
		Slug:              req.Slug,
		Description:       req.Description,
		Tags:              req.Tags,
		Enabled:           lo.FromPtrOr(req.Enabled, defaults.Enabled),
		TimeoutSecs:       req.TimeoutSecs,
		MaxConcurrentRuns: req.MaxConcurrentRuns,
		MaxParallelSteps:  req.MaxParallelSteps,
		UndoOnFailure:     req.UndoOnFailure,
		VersionPolicy:     cmp.Or(domain.VersionPolicy(req.VersionPolicy), defaults.VersionPolicy),
		CreatedBy:         actorFromContext(ctx),
		UpdatedBy:         actorFromContext(ctx),
	}

	if err := validatePipelineConfig(wf.MaxParallelSteps); err != nil {
		return nil, nil, huma.Error400BadRequest(err.Error())
	}

	return wf, candidateSteps, nil
}

type GetPipelineInput struct {
	PipelineID string `path:"pipeline_id"`
}
type GetPipelineOutput struct {
	Body pipelineResponse
}

func (s *Server) handleGetPipeline(ctx context.Context, input *GetPipelineInput) (*GetPipelineOutput, error) {
	wf, err := s.ownedPipeline(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}

	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.pipelineStore().ListStepsByPipelineScoped(ctx, scope, wf.ID)
	if err != nil {
		return nil, internalError("failed to list pipeline steps", err)
	}

	return &GetPipelineOutput{Body: pipelineResponse{Pipeline: newPipeline(wf), Steps: newPipelineSteps(steps)}}, nil
}

type ListPipelinesInput struct {
	TagKey   string `query:"tag_key"`
	TagValue string `query:"tag_value"`
	Limit    string `query:"limit"`
	Cursor   string `query:"cursor"`
}
type ListPipelinesOutput struct {
	Body Page[Pipeline]
}

func (s *Server) handleListPipelines(ctx context.Context, input *ListPipelinesInput) (*ListPipelinesOutput, error) {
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

	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}

	var found []domain.Pipeline
	if input.TagKey != "" {
		found, err = s.pipelineStore().ListPipelinesByTagScoped(ctx, scope, input.TagKey, input.TagValue, limit+1, cursor)
	} else {
		found, err = s.pipelineStore().ListPipelinesScoped(ctx, scope, limit+1, cursor)
	}
	if err != nil {
		return nil, internalError("failed to list pipelines", err)
	}

	return &ListPipelinesOutput{Body: paginatedResult(answersOf(found, newPipeline), limit, func(wf Pipeline) string {
		return rowCursor(wf.CreatedAt, wf.ID)
	})}, nil
}

type UpdatePipelineInput struct {
	PipelineID string `path:"pipeline_id"`
	// The handler validates the request fields directly at its start, so the
	// generic reflection pass skips the body.
	Body updatePipelineRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}

type updatePipelineResponseBody struct {
	*Pipeline

	Steps                       []PipelineStep `json:"steps"`
	ActiveRunsOnPreviousVersion *int           `json:"active_runs_on_previous_version,omitempty"`
	PreviousVersionID           string         `json:"previous_version_id,omitempty"`
}

type UpdatePipelineOutput struct {
	Body updatePipelineResponseBody
}

func (s *Server) handleUpdatePipeline(ctx context.Context, input *UpdatePipelineInput) (*UpdatePipelineOutput, error) {
	req := input.Body
	if err := validateUpdatePipelineRequest(&req); err != nil {
		return nil, err
	}
	state, err := editRow(ctx, s, store.EditedPipeline, input.PipelineID, func(ctx context.Context) (*updatePipelineState, string, error) {
		wf, err := s.ownedPipeline(ctx, input.PipelineID)
		if err != nil {
			return nil, "", err
		}
		state, err := s.editPipeline(ctx, wf, req)
		return state, wf.ProjectID, err
	})
	if err != nil {
		return nil, err
	}
	if state.unchanged {
		return s.unchangedPipelineOutput(ctx, state)
	}

	resp, err := s.updatedPipelineResponse(ctx, state, req)
	if err != nil {
		return nil, err
	}
	return &UpdatePipelineOutput{Body: resp}, nil
}

// editPipeline checks an edit of wf and writes it as the next version, unless it changes nothing.
func (s *Server) editPipeline(ctx context.Context, wf *domain.Pipeline, req updatePipelineRequest) (*updatePipelineState, error) {
	if err := s.requirePipelineEnvironment(ctx, wf.ID); err != nil {
		return nil, err
	}
	state, err := s.preparePipelineUpdate(ctx, wf, req)
	if err != nil {
		return nil, err
	}
	if state.unchanged, err = s.pipelineUpdateIsNoop(ctx, state, req); err != nil {
		return nil, err
	}
	if state.unchanged {
		return state, nil
	}
	if err := s.persistPipelineUpdate(ctx, state, req); err != nil {
		return nil, err
	}
	return state, nil
}

func (s *Server) unchangedPipelineOutput(ctx context.Context, state *updatePipelineState) (*UpdatePipelineOutput, error) {
	wf := state.pipeline
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.pipelineStore().ListStepsByPipelineScoped(ctx, scope, wf.ID)
	if err != nil {
		return nil, internalError("failed to list pipeline steps", err)
	}
	wf.UpdatedBy = state.before.UpdatedBy
	return &UpdatePipelineOutput{Body: updatePipelineResponseBody{Pipeline: newPipeline(wf), Steps: newPipelineSteps(steps)}}, nil
}

// preparePipelineUpdate checks an edit of wf and applies its settings to wf. It writes nothing.
func (s *Server) preparePipelineUpdate(ctx context.Context, wf *domain.Pipeline, req updatePipelineRequest) (*updatePipelineState, error) {
	state := newUpdatePipelineState(wf)
	if err := s.preparePipelineStepUpdate(ctx, state, req); err != nil {
		return nil, err
	}
	if err := s.applyPipelineUpdate(ctx, state, req); err != nil {
		return nil, err
	}
	return state, nil
}

type updatePipelineState struct {
	pipeline          *domain.Pipeline
	before            domain.Pipeline
	candidateSteps    []domain.PipelineStep
	previousVersionID string
	previousVersion   int
	// unchanged means the request changes nothing, so no version was written.
	unchanged bool
}

func newUpdatePipelineState(wf *domain.Pipeline) *updatePipelineState {
	return &updatePipelineState{
		pipeline:          wf,
		before:            *wf,
		previousVersionID: wf.VersionID,
		previousVersion:   wf.Version,
	}
}

// pipelineUpdateIsNoop reports whether the edit changes nothing about the
// pipeline definition. A save that changes nothing returns the existing
// version and writes no new one.
func (s *Server) pipelineUpdateIsNoop(ctx context.Context, state *updatePipelineState, req updatePipelineRequest) (bool, error) {
	var existing []domain.PipelineStep
	if req.Steps != nil {
		scope, err := requestProjectScope(state.pipeline.ProjectID)
		if err != nil {
			return false, err
		}
		existing, err = s.pipelineStore().ListStepsByPipelineScoped(ctx, scope, state.pipeline.ID)
		if err != nil {
			return false, internalError("failed to load existing pipeline steps", err)
		}
	}
	return pipelineDefinitionUnchanged(&state.before, state.pipeline, req.Steps, state.candidateSteps, existing), nil
}

func (s *Server) preparePipelineStepUpdate(ctx context.Context, state *updatePipelineState, req updatePipelineRequest) error {
	if req.Steps == nil {
		return nil
	}
	wf := state.pipeline
	if err := s.validatePipelineSteps(ctx, *req.Steps); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	if err := s.checkPipelineStepLimit(wf.ProjectID, len(*req.Steps)); err != nil {
		return err
	}
	for i := range *req.Steps {
		step := &(*req.Steps)[i]
		// A run of it would start itself again until the nesting limit failed it.
		if step.SubPipelineID == wf.ID {
			return huma.Error400BadRequest(fmt.Sprintf("step %s cannot run its own pipeline", step.StepRef))
		}
	}
	if err := s.validatePipelineStepProjectReferences(ctx, wf.ProjectID, *req.Steps); err != nil {
		return err
	}

	candidateSteps := pipelineStepsFromRequests(*req.Steps)
	if err := s.requireStepsEnvironment(ctx, candidateSteps); err != nil {
		return err
	}
	if err := s.validatePipelinePolicy(ctx, wf.ProjectID, candidateSteps); err != nil {
		return pipelinePolicyError(err, http.StatusBadRequest)
	}
	if err := s.ensurePipelineStepRefsNotRemoved(ctx, wf, *req.Steps); err != nil {
		return err
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return err
	}
	if err := s.pipelineStore().CheckPipelineLoop(ctx, scope, wf.ID, candidateSteps); err != nil {
		return pipelineWriteError(err, wf.Slug, "failed to check the pipeline for loops")
	}
	state.candidateSteps = candidateSteps
	return nil
}

func (s *Server) ensurePipelineStepRefsNotRemoved(ctx context.Context, wf *domain.Pipeline, requested []pipelineStepRequest) error {
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return err
	}
	existingSteps, err := s.pipelineStore().ListStepsByPipelineScoped(ctx, scope, wf.ID)
	if err != nil {
		return internalError("failed to load existing pipeline steps", err)
	}
	requestedRefs := make(map[string]struct{}, len(requested))
	for i := range requested {
		stepReq := &requested[i]
		requestedRefs[stepReq.StepRef] = struct{}{}
	}
	for i := range existingSteps {
		step := &existingSteps[i]
		if _, ok := requestedRefs[step.StepRef]; !ok {
			return huma.Error400BadRequest(fmt.Sprintf("removing step_ref %q is not supported; disable it with step overrides instead", step.StepRef))
		}
	}
	return nil
}

//nolint:gocognit,gocyclo,cyclop // Tenant checks of the new definition precede its transaction.
func (s *Server) applyPipelineUpdate(ctx context.Context, state *updatePipelineState, req updatePipelineRequest) error {
	wf := state.pipeline
	if req.Name != nil {
		wf.Name = *req.Name
	}
	if req.Slug != nil && *req.Slug != wf.Slug {
		if err := requireSlug(*req.Slug); err != nil {
			return err
		}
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
	if req.UndoOnFailure != nil {
		wf.UndoOnFailure = *req.UndoOnFailure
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
	if err := validatePipelineConfig(wf.MaxParallelSteps); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	wf.UpdatedBy = actorFromContext(ctx)
	return nil
}

func (s *Server) persistPipelineUpdate(ctx context.Context, state *updatePipelineState, req updatePipelineRequest) error {
	wf := state.pipeline
	var err error
	if req.Steps == nil {
		err = s.pipelineStore().UpdatePipeline(ctx, wf)
	} else {
		err = s.pipelineStore().PublishPipeline(ctx, wf, state.candidateSteps)
	}
	if err != nil {
		return pipelineWriteError(err, wf.Slug, "failed to update pipeline")
	}
	return nil
}

// pipelineWriteError answers a pipeline version that could not be written. editRow answers
// store.ErrRowChanged, which passes through.
func pipelineWriteError(err error, slug, message string) error {
	var loop *store.PipelineLoopError
	switch {
	case errors.Is(err, store.ErrRowChanged):
		return err
	case errors.Is(err, store.ErrPipelineSlugConflict):
		return pipelineSlugConflict(slug)
	case errors.As(err, &loop):
		return huma.Error400BadRequest(loop.Error())
	}
	return internalError(message, err)
}

func (s *Server) updatedPipelineResponse(ctx context.Context, state *updatePipelineState, req updatePipelineRequest) (updatePipelineResponseBody, error) {
	wf := state.pipeline
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return updatePipelineResponseBody{}, err
	}
	steps, err := s.pipelineStore().ListStepsByPipelineScoped(ctx, scope, wf.ID)
	if err != nil {
		return updatePipelineResponseBody{}, internalError("failed to list pipeline steps", err)
	}

	resp := updatePipelineResponseBody{Pipeline: newPipeline(wf), Steps: newPipelineSteps(steps)}
	s.emitPipelineUpdatedAudit(ctx, state, req, &resp)
	return resp, nil
}

func (s *Server) emitPipelineUpdatedAudit(
	ctx context.Context,
	state *updatePipelineState,
	req updatePipelineRequest,
	resp *updatePipelineResponseBody,
) {
	wf := state.pipeline
	if state.previousVersionID != "" && state.previousVersion >= 1 {
		count, countErr := s.pipelineStore().CountActivePipelineRunsByVersion(ctx, wf.ID, state.previousVersionID)
		if countErr != nil {
			slog.Warn("failed to count active runs on previous version", fieldPipelineID, wf.ID, fieldVersionID, state.previousVersionID, fieldError, countErr)
		}
		if countErr == nil && count > 0 {
			resp.ActiveRunsOnPreviousVersion = &count
			resp.PreviousVersionID = state.previousVersionID
		}
		if req.BreakingChange != nil && *req.BreakingChange && countErr == nil && count > 0 {
			s.emitAuditEvent(ctx, domain.AuditActionPipelineUpdatedBreaking, fieldPipeline, wf.ID, map[string]any{
				fieldPreviousVersionID:            state.previousVersionID,
				"active_runs_on_previous_version": count,
				fieldNewVersion:                   wf.Version,
			})
		} else {
			s.emitAuditEvent(ctx, domain.AuditActionPipelineUpdated, fieldPipeline, wf.ID, map[string]any{
				fieldChanges:           req,
				fieldName:              wf.Name,
				fieldPreviousVersionID: state.previousVersionID,
				fieldNewVersion:        wf.Version,
			})
		}
		return
	}
	s.emitAuditEvent(ctx, domain.AuditActionPipelineUpdated, fieldPipeline, wf.ID, map[string]any{
		fieldChanges:    req,
		fieldName:       wf.Name,
		fieldNewVersion: wf.Version,
	})
}

type DeletePipelineInput struct {
	PipelineID string `path:"pipeline_id"`
}

func (s *Server) handleDeletePipeline(ctx context.Context, input *DeletePipelineInput) (*struct{}, error) {
	wf, err := s.ownedPipeline(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	if err := s.requirePipelineEnvironment(ctx, wf.ID); err != nil {
		return nil, err
	}

	activeCount, countErr := s.pipelineStore().CountRunningPipelineRuns(ctx, input.PipelineID)
	if countErr != nil {
		return nil, internalError("failed to check active pipeline runs", countErr)
	}
	if activeCount > 0 {
		return nil, huma.Error409Conflict(fmt.Sprintf("pipeline has %d active run(s) -- cancel them before deleting", activeCount))
	}

	if err := s.pipelineStore().DeletePipeline(ctx, input.PipelineID); err != nil {
		return nil, internalError("failed to delete pipeline", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionPipelineDeleted, fieldPipeline, input.PipelineID, map[string]any{
		fieldName: wf.Name,
		fieldSlug: wf.Slug,
	})

	return noBody[struct{}]()
}

type TriggerPipelineInput struct {
	PipelineID string `path:"pipeline_id"`
	// The request body has no validate tags, and the handler checks the run's
	// tags and reserved values itself, so the generic reflection pass skips it.
	Body triggerPipelineRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}
type TriggerPipelineOutput struct {
	Body *domain.PipelineRun
}

// triggerPipelineError is the answer to a trigger the engine refused or could not carry out.
func triggerPipelineError(pipelineID string, err error) error {
	return internalError("failed to trigger pipeline", fmt.Errorf("pipeline %s: %w", pipelineID, err))
}

//nolint:gocyclo,maintidx,cyclop // Access, admission and idempotency of a trigger stay in one place.
func (s *Server) handleTriggerPipeline(ctx context.Context, input *TriggerPipelineInput) (*TriggerPipelineOutput, error) {
	if s.pipelineEngine == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline engine unavailable")
	}

	pipelineID := input.PipelineID
	wf, err := s.ownedPipeline(ctx, pipelineID)
	if err != nil {
		return nil, err
	}
	if err := s.startTargets().CheckEnvironment(ctx, accessActor(ctx), fieldPipeline, pipelineID); err != nil {
		return nil, startEnvironmentError(err, "pipeline not found")
	}

	if !wf.Enabled {
		return nil, huma.Error409Conflict("pipeline is disabled")
	}

	req := input.Body
	if len(req.Tags) > 0 {
		if err := validateTriggerTags(req.Tags); err != nil {
			return nil, huma.Error400BadRequest(err.Error())
		}
	}
	if req.TriggeredBy == domain.TriggerCron {
		return nil, huma.Error400BadRequest("triggered_by cron is reserved for scheduled runs")
	}

	if _, err := requestProjectScope(wf.ProjectID); err != nil {
		return nil, err
	}

	// The engine checks the project's policy against the steps the run will have, after canary
	// routing and overrides, so the handler does not read them a second time.
	triggeredBy := cmp.Or(req.TriggeredBy, domain.TriggerManual)

	asked, err := s.askedForPipeline(ctx, triggeredBy, req.Tags)
	if err != nil {
		return nil, err
	}
	run, err := s.pipelineEngine.TriggerAskedPipeline(ctx, wf, req.ProjectID, req.Payload, triggeredBy, req.StepOverrides, req.Tags, asked)
	if err != nil {
		return nil, triggerPipelineError(pipelineID, err)
	}

	// Stamp audit field -- engine doesn't have access to actor context.
	if actor := actorFromContext(ctx); actor != "" {
		run.CreatedBy = actor
	}

	if len(req.Labels) > 0 {
		if err := s.pipelineRunStore().CreatePipelineRunLabels(ctx, run.ID, req.Labels); err != nil {
			return nil, internalError("failed to persist pipeline run labels", err)
		}
	}

	markRequestAudited(ctx)

	return &TriggerPipelineOutput{Body: run}, nil
}

type DryRunPipelineInput struct {
	PipelineID string `path:"pipeline_id"`
	// The handler validates the request fields directly at its start, so the
	// generic reflection pass skips the body.
	Body dryRunPipelineRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}

// checkedPipeline is the answer of a dry run that passed. One that did not is refused.
type checkedPipeline struct {
	Valid     bool `json:"valid"`
	StepCount int  `json:"step_count"`
}

type DryRunPipelineOutput struct {
	Body checkedPipeline
}

func (s *Server) handleDryRunPipeline(ctx context.Context, input *DryRunPipelineInput) (*DryRunPipelineOutput, error) {
	req := input.Body
	if err := validateDryRunPipelineRequest(&req); err != nil {
		return nil, err
	}
	wf, err := s.ownedPipeline(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}

	if len(req.Steps) == 0 {
		scope, err := requestProjectScope(wf.ProjectID)
		if err != nil {
			return nil, err
		}
		steps, err := s.pipelineStore().ListStepsByPipelineScoped(ctx, scope, input.PipelineID)
		if err != nil {
			return nil, internalError("failed to list pipeline steps", err)
		}
		if err := pipelines.ValidateDAG(steps); err != nil {
			return nil, huma.Error400BadRequest(err.Error())
		}
		return s.validDryRun(ctx, input.PipelineID, "existing_steps", len(steps)), nil
	}

	if err := s.validatePipelineSteps(ctx, req.Steps); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	steps := pipelineStepEdges(req.Steps)
	if err := pipelines.ValidateDAG(steps); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	return s.validDryRun(ctx, input.PipelineID, "request_steps", len(steps)), nil
}

// validDryRun records a dry run that passed and answers it.
func (s *Server) validDryRun(ctx context.Context, pipelineID, mode string, stepCount int) *DryRunPipelineOutput {
	s.emitAuditEvent(ctx, domain.AuditActionPipelineDryRun, fieldPipeline, pipelineID, map[string]any{
		fieldStepCount: stepCount,
		"mode":         mode,
	})
	return &DryRunPipelineOutput{Body: checkedPipeline{Valid: true, StepCount: stepCount}}
}

// pipelineStepEdges is what the DAG check reads of requested steps.
func pipelineStepEdges(requested []pipelineStepRequest) []domain.PipelineStep {
	steps := make([]domain.PipelineStep, 0, len(requested))
	for i := range requested {
		steps = append(steps, domain.PipelineStep{StepRef: requested[i].StepRef, DependsOn: requested[i].DependsOn})
	}
	return steps
}

type pipelinePlanRequest struct {
	StepOverrides []domain.StepOverride `json:"step_overrides,omitempty"`
}

type PipelinePlanInput struct {
	PipelineID string `path:"pipeline_id"`
	Body       pipelinePlanRequest
}

// pipelinePlan is the order in which a run of the pipeline would take its steps.
type pipelinePlan struct {
	PipelineID       string   `json:"pipeline_id"`
	PipelineVersion  int      `json:"pipeline_version"`
	StepCount        int      `json:"step_count"`
	Roots            []string `json:"roots" doc:"The steps that wait for no other"`
	TopologicalOrder []string `json:"topological_order"`
}

type PipelinePlanOutput struct {
	Body pipelinePlan
}

func (s *Server) handlePipelinePlan(ctx context.Context, input *PipelinePlanInput) (*PipelinePlanOutput, error) {
	pipelineID := input.PipelineID
	req := input.Body

	wf, err := s.ownedPipeline(ctx, pipelineID)
	if err != nil {
		return nil, err
	}

	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.pipelineStore().ListStepsByPipelineVersionScoped(ctx, scope, pipelineID, wf.Version)
	if err != nil {
		return nil, internalError("failed to load pipeline steps", err)
	}

	if len(req.StepOverrides) > 0 {
		steps, err = pipelines.ApplyNewRunOverrides(steps, req.StepOverrides)
		if err != nil {
			return nil, huma.Error400BadRequest(err.Error())
		}
	}

	if err := pipelines.ValidateDAG(steps); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	s.emitAuditEvent(ctx, domain.AuditActionPipelinePlanRequested, fieldPipeline, pipelineID, map[string]any{
		fieldStepCount:     len(steps),
		"override_count":   len(req.StepOverrides),
		"pipeline_version": wf.Version,
	})

	return &PipelinePlanOutput{Body: pipelinePlan{
		PipelineID:       pipelineID,
		PipelineVersion:  wf.Version,
		StepCount:        len(steps),
		Roots:            pipelines.Roots(steps),
		TopologicalOrder: pipelines.PlanOrder(steps),
	}}, nil
}

type PipelineGraphInput struct {
	PipelineID string `path:"pipeline_id"`
	Format     string `query:"format"`
}
type PipelineGraphOutput struct {
	Body pipelineGraphResponse
}

func (s *Server) handlePipelineGraph(ctx context.Context, input *PipelineGraphInput) (*PipelineGraphOutput, error) {
	pipelineID := input.PipelineID
	format := strings.ToLower(input.Format)

	wf, err := s.ownedPipeline(ctx, pipelineID)
	if err != nil {
		return nil, err
	}

	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.pipelineStore().ListStepsByPipelineScoped(ctx, scope, pipelineID)
	if err != nil {
		return nil, internalError("failed to list pipeline steps", err)
	}

	adjacency := pipelines.Adjacency(steps)
	resp := pipelineGraphResponse{PipelineID: pipelineID, Roots: pipelines.Roots(steps)}
	if format == "dot" {
		resp.DOT = buildPipelineDOT(adjacency)
		return &PipelineGraphOutput{Body: resp}, nil
	}
	resp.Adjacency = adjacency
	return &PipelineGraphOutput{Body: resp}, nil
}

func buildPipelineDOT(adjacency map[string][]string) string {
	var b strings.Builder
	b.WriteString("digraph pipeline {\n")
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

type clonePipelineRequest struct {
	Name      string `json:"name,omitempty"`
	Slug      string `json:"slug,omitempty"`
	ProjectID string `json:"project_id,omitempty"`
}

type ClonePipelineInput struct {
	PipelineID string `path:"pipeline_id"`
	Body       clonePipelineRequest
}
type ClonePipelineOutput struct {
	Body pipelineResponse
}

//nolint:gocyclo,maintidx,cyclop // The environment checks and the clone transaction stay together.
func (s *Server) handleClonePipeline(ctx context.Context, input *ClonePipelineInput) (*ClonePipelineOutput, error) {
	sourceID := input.PipelineID

	sourceWf, err := s.ownedPipeline(ctx, sourceID)
	if err != nil {
		return nil, err
	}
	if err := s.requirePipelineEnvironment(ctx, sourceID); err != nil {
		return nil, err
	}

	req := input.Body

	newName := cmp.Or(req.Name, sourceWf.Name+" (copy)")
	newSlug := cmp.Or(req.Slug, sourceWf.Slug+"-copy")
	if err := requireSlug(newSlug); err != nil {
		return nil, err
	}
	projectID := sourceWf.ProjectID
	if req.ProjectID != "" && req.ProjectID != sourceWf.ProjectID {
		return nil, huma.Error404NotFound("pipeline not found")
	}

	newWf := &domain.Pipeline{
		ProjectID:           projectID,
		Name:                newName,
		Slug:                newSlug,
		Description:         sourceWf.Description,
		Enabled:             sourceWf.Enabled,
		TimeoutSecs:         sourceWf.TimeoutSecs,
		MaxConcurrentRuns:   sourceWf.MaxConcurrentRuns,
		MaxParallelSteps:    sourceWf.MaxParallelSteps,
		UndoOnFailure:       sourceWf.UndoOnFailure,
		Tags:                sourceWf.Tags,
		VersionPolicy:       sourceWf.VersionPolicy,
		BackwardsCompatible: sourceWf.BackwardsCompatible,
		CreatedBy:           actorFromContext(ctx),
		UpdatedBy:           actorFromContext(ctx),
	}
	// The source may predate this check.
	if err := validatePipelineConfig(newWf.MaxParallelSteps); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	scope, err := requestProjectScope(sourceWf.ProjectID)
	if err != nil {
		return nil, err
	}
	sourceSteps, err := s.pipelineStore().ListStepsByPipelineScoped(ctx, scope, sourceID)
	if err != nil {
		return nil, internalError("failed to list source pipeline steps", err)
	}
	if err := s.requireStepsEnvironment(ctx, sourceSteps); err != nil {
		return nil, err
	}
	if err := s.validatePipelinePolicy(ctx, newWf.ProjectID, sourceSteps); err != nil {
		return nil, pipelinePolicyError(err, http.StatusBadRequest)
	}

	newSteps := slices.Clone(sourceSteps)
	for i := range newSteps {
		// The source step under a new identity, so that no field is left out.
		newSteps[i].ID = ""
		newSteps[i].CreatedAt = time.Time{}
	}
	if err := s.pipelineStore().CreatePipeline(ctx, newWf, newSteps...); err != nil {
		return nil, pipelineWriteError(err, newSlug, "failed to clone pipeline")
	}

	s.emitAuditEvent(ctx, domain.AuditActionPipelineCloned, fieldPipeline, newWf.ID, map[string]any{
		"source_pipeline_id": sourceID,
		"new_name":           newWf.Name,
		"new_slug":           newWf.Slug,
		fieldStepCount:       len(newSteps),
	})

	return &ClonePipelineOutput{Body: pipelineResponse{Pipeline: newPipeline(newWf), Steps: newPipelineSteps(newSteps)}}, nil
}

type GetActiveVersionsInput struct {
	PipelineID string `path:"pipeline_id"`
}
type activeVersionsResponseBody struct {
	PipelineID string                `json:"pipeline_id"`
	Versions   []store.ActiveVersion `json:"versions"`
}

type GetActiveVersionsOutput struct {
	Body activeVersionsResponseBody
}

func (s *Server) handleGetActiveVersions(ctx context.Context, input *GetActiveVersionsInput) (*GetActiveVersionsOutput, error) {
	wf, err := s.ownedPipeline(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	versions, err := s.pipelineStore().ListActivePipelineVersionsScoped(ctx, scope, input.PipelineID)
	if err != nil {
		return nil, internalError("failed to list active versions", fmt.Errorf("pipeline %s: %w", input.PipelineID, err))
	}
	if versions == nil {
		versions = []store.ActiveVersion{}
	}

	return &GetActiveVersionsOutput{Body: activeVersionsResponseBody{
		PipelineID: input.PipelineID,
		Versions:   versions,
	}}, nil
}
