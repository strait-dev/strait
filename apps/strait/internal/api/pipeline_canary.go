package api

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

type CreateCanaryDeploymentRequest struct {
	PipelineID    string                       `json:"pipeline_id" validate:"required"`
	SourceVersion int                          `json:"source_version" validate:"required,min=1"`
	TargetVersion int                          `json:"target_version" validate:"required,min=1"`
	TrafficPct    int                          `json:"traffic_pct" validate:"min=0,max=100"`
	AutoPromote   *pipelines.AutoPromoteConfig `json:"auto_promote,omitempty"`
}

type CreateCanaryInput struct {
	// The handler validates the request fields directly at its start, so the
	// generic reflection pass skips the body.
	Body CreateCanaryDeploymentRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}

type CreateCanaryOutput struct {
	Body *domain.CanaryDeployment
}

func (s *Server) handleCreateCanaryDeployment(ctx context.Context, input *CreateCanaryInput) (*CreateCanaryOutput, error) {
	req := input.Body

	if err := validateCreateCanaryDeploymentRequest(&req); err != nil {
		return nil, err
	}

	if err := pipelines.ValidateCanaryRequest(req.PipelineID, req.SourceVersion, req.TargetVersion, req.TrafficPct); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	wf, err := s.ownedPipeline(ctx, req.PipelineID)
	if err != nil {
		return nil, err
	}
	if err := s.requireCanaryEnvironment(ctx, wf.ID, req.SourceVersion, req.TargetVersion); err != nil {
		return nil, err
	}

	canary := &domain.CanaryDeployment{
		PipelineID:    req.PipelineID,
		ProjectID:     wf.ProjectID,
		SourceVersion: req.SourceVersion,
		TargetVersion: req.TargetVersion,
		TrafficPct:    req.TrafficPct,
		Status:        "active",
		AutoPromote:   pipelines.MarshalAutoPromoteConfig(req.AutoPromote),
	}

	if err := s.pipelineCanaryStore().CreateCanaryDeployment(ctx, canary); err != nil {
		if errors.Is(err, store.ErrCanaryAlreadyActive) {
			return nil, huma.Error409Conflict("an active canary deployment already exists for this pipeline")
		}
		if _, ok := errors.AsType[*store.PipelineLoopError](err); ok {
			return nil, pipelineWriteError(err, wf.Slug, "failed to create canary deployment")
		}
		return nil, internalError("failed to create canary deployment", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionCanaryDeploymentCreated, "canary_deployment", canary.ID, map[string]any{
		fieldPipelineID:  req.PipelineID,
		"source_version": req.SourceVersion,
		"target_version": req.TargetVersion,
		fieldTrafficPct:  req.TrafficPct,
	})

	return &CreateCanaryOutput{Body: canary}, nil
}

type UpdateCanaryRequest struct {
	TrafficPct int `json:"traffic_pct" validate:"min=0,max=100"`
}

type UpdateCanaryInput struct {
	PipelineID string `path:"pipelineID"`
	// The handler validates the request fields directly at its start, so the
	// generic reflection probe skips the body.
	Body UpdateCanaryRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}

type UpdateCanaryOutput struct {
	Body *domain.CanaryDeployment
}

func (s *Server) handleUpdateCanaryDeployment(ctx context.Context, input *UpdateCanaryInput) (*UpdateCanaryOutput, error) {
	if err := validateUpdateCanaryRequest(&input.Body); err != nil {
		return nil, err
	}

	scope, err := s.canaryScope(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	if err := s.requirePipelineEnvironment(ctx, input.PipelineID); err != nil {
		return nil, err
	}

	// Fetch before mutating so we have a snapshot to return.
	canary, err := s.pipelineCanaryStore().GetActiveCanaryDeployment(ctx, scope, input.PipelineID)
	if err != nil {
		if errors.Is(err, store.ErrCanaryNotFound) {
			return nil, huma.Error404NotFound("no active canary deployment found for this pipeline")
		}
		return nil, internalError("failed to load canary deployment", err)
	}

	if err := s.pipelineCanaryStore().UpdateCanaryDeploymentTraffic(ctx, scope, input.PipelineID, input.Body.TrafficPct); err != nil {
		if errors.Is(err, store.ErrCanaryNotFound) {
			return nil, huma.Error404NotFound("no active canary deployment found for this pipeline")
		}
		return nil, internalError("failed to update canary deployment", err)
	}
	canary.TrafficPct = input.Body.TrafficPct

	if input.Body.TrafficPct >= 100 {
		if err := s.pipelineCanaryStore().CompleteCanaryDeployment(ctx, scope, input.PipelineID, wordCompleted); err != nil {
			return nil, internalError("failed to complete canary deployment", err)
		}
		canary.Status = wordCompleted
	}

	s.emitAuditEvent(ctx, domain.AuditActionCanaryDeploymentUpdated, "canary_deployment", input.PipelineID, map[string]any{
		fieldPipelineID: input.PipelineID,
		fieldTrafficPct: input.Body.TrafficPct,
	})

	return &UpdateCanaryOutput{Body: canary}, nil
}

type RollbackCanaryInput struct {
	PipelineID string `path:"pipelineID"`
}

type RollbackCanaryOutput struct {
	Body map[string]any
}

func (s *Server) handleRollbackCanaryDeployment(ctx context.Context, input *RollbackCanaryInput) (*RollbackCanaryOutput, error) {
	scope, err := s.canaryScope(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}
	if err := s.requirePipelineEnvironment(ctx, input.PipelineID); err != nil {
		return nil, err
	}

	if err := s.pipelineCanaryStore().CompleteCanaryDeployment(ctx, scope, input.PipelineID, "rolled_back"); err != nil {
		if errors.Is(err, store.ErrCanaryNotFound) {
			return nil, huma.Error404NotFound("no active canary deployment found for this pipeline")
		}
		return nil, internalError("failed to rollback canary deployment", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionCanaryDeploymentRolledBack, "canary_deployment", input.PipelineID, map[string]any{
		fieldPipelineID: input.PipelineID,
	})

	return &RollbackCanaryOutput{Body: map[string]any{
		fieldPipelineID: input.PipelineID,
		fieldTrafficPct: 0,
		fieldStatus:     "rolled_back",
	}}, nil
}

type GetCanaryStatusInput struct {
	PipelineID string `path:"pipelineID"`
}

type GetCanaryStatusOutput struct {
	Body *domain.CanaryDeployment
}

func (s *Server) handleGetCanaryStatus(ctx context.Context, input *GetCanaryStatusInput) (*GetCanaryStatusOutput, error) {
	scope, err := s.canaryScope(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}

	canary, err := s.pipelineCanaryStore().GetActiveCanaryDeployment(ctx, scope, input.PipelineID)
	if err != nil {
		if errors.Is(err, store.ErrCanaryNotFound) {
			return nil, huma.Error404NotFound("no active canary deployment found for this pipeline")
		}
		return nil, internalError("failed to load canary deployment", err)
	}

	return &GetCanaryStatusOutput{Body: canary}, nil
}

// requireCanaryEnvironment checks the pipeline as it is and each version the
// new canary would send traffic to.
func (s *Server) requireCanaryEnvironment(ctx context.Context, pipelineID string, versions ...int) error {
	if err := s.requirePipelineEnvironment(ctx, pipelineID); err != nil {
		return err
	}
	for _, version := range versions {
		err := s.startTargets().CheckRunEnvironment(ctx, accessActor(ctx), pipelineID, version)
		if err != nil {
			return startEnvironmentError(err, "pipeline not found")
		}
	}
	return nil
}

// canaryScope is the project of a pipeline the caller may reach.
func (s *Server) canaryScope(ctx context.Context, pipelineID string) (store.ProjectScope, error) {
	wf, err := s.ownedPipeline(ctx, pipelineID)
	if err != nil {
		return store.ProjectScope{}, err
	}
	return requestProjectScope(wf.ProjectID)
}
