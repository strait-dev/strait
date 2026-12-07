package api

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflow"
)

type CreateCanaryDeploymentRequest struct {
	WorkflowID    string                      `json:"workflow_id" validate:"required"`
	SourceVersion int                         `json:"source_version" validate:"required,min=1"`
	TargetVersion int                         `json:"target_version" validate:"required,min=1"`
	TrafficPct    int                         `json:"traffic_pct" validate:"min=0,max=100"`
	AutoPromote   *workflow.AutoPromoteConfig `json:"auto_promote,omitempty"`
}

type CreateCanaryInput struct {
	Body CreateCanaryDeploymentRequest
}

type CreateCanaryOutput struct {
	Body *domain.CanaryDeployment
}

func (s *Server) handleCreateCanaryDeployment(ctx context.Context, input *CreateCanaryInput) (*CreateCanaryOutput, error) {
	req := input.Body

	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}

	if err := workflow.ValidateCanaryRequest(req.WorkflowID, req.SourceVersion, req.TargetVersion, req.TrafficPct); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	wf, err := s.workflowForCanaryDeployment(ctx, req.WorkflowID)
	if err != nil {
		return nil, err
	}
	if err := s.requireCanaryEnvironment(ctx, wf.ID, req.SourceVersion, req.TargetVersion); err != nil {
		return nil, err
	}

	canary := &domain.CanaryDeployment{
		WorkflowID:    req.WorkflowID,
		ProjectID:     wf.ProjectID,
		SourceVersion: req.SourceVersion,
		TargetVersion: req.TargetVersion,
		TrafficPct:    req.TrafficPct,
		Status:        "active",
		AutoPromote:   workflow.MarshalAutoPromoteConfig(req.AutoPromote),
	}

	if err := s.store.CreateCanaryDeployment(ctx, canary); err != nil {
		if errors.Is(err, store.ErrCanaryAlreadyActive) {
			return nil, huma.Error409Conflict("an active canary deployment already exists for this workflow")
		}
		return nil, huma.Error500InternalServerError("failed to create canary deployment")
	}

	s.emitAuditEvent(ctx, domain.AuditActionCanaryDeploymentCreated, "canary_deployment", canary.ID, map[string]any{
		"workflow_id":    req.WorkflowID,
		"source_version": req.SourceVersion,
		"target_version": req.TargetVersion,
		"traffic_pct":    req.TrafficPct,
	})

	return &CreateCanaryOutput{Body: canary}, nil
}

type UpdateCanaryRequest struct {
	TrafficPct int `json:"traffic_pct" validate:"min=0,max=100"`
}

type UpdateCanaryInput struct {
	WorkflowID string `path:"workflowID"`
	Body       UpdateCanaryRequest
}

type UpdateCanaryOutput struct {
	Body *domain.CanaryDeployment
}

func (s *Server) handleUpdateCanaryDeployment(ctx context.Context, input *UpdateCanaryInput) (*UpdateCanaryOutput, error) {
	if err := s.validate.Struct(&input.Body); err != nil {
		return nil, newValidationError(err)
	}

	scope, err := s.canaryScope(ctx, input.WorkflowID)
	if err != nil {
		return nil, err
	}
	if err := s.requireWorkflowEnvironment(ctx, input.WorkflowID); err != nil {
		return nil, err
	}

	// Fetch before mutating so we have a snapshot to return.
	canary, err := s.store.GetActiveCanaryDeployment(ctx, scope, input.WorkflowID)
	if err != nil {
		if errors.Is(err, store.ErrCanaryNotFound) {
			return nil, huma.Error404NotFound("no active canary deployment found for this workflow")
		}
		return nil, huma.Error500InternalServerError("failed to load canary deployment")
	}

	if err := s.store.UpdateCanaryDeploymentTraffic(ctx, scope, input.WorkflowID, input.Body.TrafficPct); err != nil {
		if errors.Is(err, store.ErrCanaryNotFound) {
			return nil, huma.Error404NotFound("no active canary deployment found for this workflow")
		}
		return nil, huma.Error500InternalServerError("failed to update canary deployment")
	}
	canary.TrafficPct = input.Body.TrafficPct

	if input.Body.TrafficPct >= 100 {
		if err := s.store.CompleteCanaryDeployment(ctx, scope, input.WorkflowID, "completed"); err != nil {
			return nil, huma.Error500InternalServerError("failed to complete canary deployment")
		}
		canary.Status = "completed"
	}

	s.emitAuditEvent(ctx, domain.AuditActionCanaryDeploymentUpdated, "canary_deployment", input.WorkflowID, map[string]any{
		"workflow_id": input.WorkflowID,
		"traffic_pct": input.Body.TrafficPct,
	})

	return &UpdateCanaryOutput{Body: canary}, nil
}

type RollbackCanaryInput struct {
	WorkflowID string `path:"workflowID"`
}

type RollbackCanaryOutput struct {
	Body map[string]any
}

func (s *Server) handleRollbackCanaryDeployment(ctx context.Context, input *RollbackCanaryInput) (*RollbackCanaryOutput, error) {
	scope, err := s.canaryScope(ctx, input.WorkflowID)
	if err != nil {
		return nil, err
	}
	if err := s.requireWorkflowEnvironment(ctx, input.WorkflowID); err != nil {
		return nil, err
	}

	// First set traffic to 0.
	if err := s.store.UpdateCanaryDeploymentTraffic(ctx, scope, input.WorkflowID, 0); err != nil {
		if errors.Is(err, store.ErrCanaryNotFound) {
			return nil, huma.Error404NotFound("no active canary deployment found for this workflow")
		}
		return nil, huma.Error500InternalServerError("failed to rollback canary deployment")
	}

	// Then mark as rolled back.
	if err := s.store.CompleteCanaryDeployment(ctx, scope, input.WorkflowID, "rolled_back"); err != nil {
		return nil, huma.Error500InternalServerError("failed to finalize canary rollback")
	}

	s.emitAuditEvent(ctx, domain.AuditActionCanaryDeploymentRolledBack, "canary_deployment", input.WorkflowID, map[string]any{
		"workflow_id": input.WorkflowID,
	})

	return &RollbackCanaryOutput{Body: map[string]any{
		"workflow_id": input.WorkflowID,
		"traffic_pct": 0,
		"status":      "rolled_back",
	}}, nil
}

type GetCanaryStatusInput struct {
	WorkflowID string `path:"workflowID"`
}

type GetCanaryStatusOutput struct {
	Body *domain.CanaryDeployment
}

func (s *Server) handleGetCanaryStatus(ctx context.Context, input *GetCanaryStatusInput) (*GetCanaryStatusOutput, error) {
	scope, err := s.canaryScope(ctx, input.WorkflowID)
	if err != nil {
		return nil, err
	}

	canary, err := s.store.GetActiveCanaryDeployment(ctx, scope, input.WorkflowID)
	if err != nil {
		if errors.Is(err, store.ErrCanaryNotFound) {
			return nil, huma.Error404NotFound("no active canary deployment found for this workflow")
		}
		return nil, huma.Error500InternalServerError("failed to load canary deployment")
	}

	return &GetCanaryStatusOutput{Body: canary}, nil
}

// requireCanaryEnvironment checks the workflow as it is and each version the
// new canary would send traffic to.
func (s *Server) requireCanaryEnvironment(ctx context.Context, workflowID string, versions ...int) error {
	if err := s.requireWorkflowEnvironment(ctx, workflowID); err != nil {
		return err
	}
	for _, version := range versions {
		err := s.startTargets().CheckRunEnvironment(ctx, accessActor(ctx), workflowID, version)
		if err != nil {
			return startEnvironmentError(err, "workflow not found")
		}
	}
	return nil
}

// canaryScope is the project of a workflow the caller may reach.
func (s *Server) canaryScope(ctx context.Context, workflowID string) (store.ProjectScope, error) {
	wf, err := s.workflowForCanaryDeployment(ctx, workflowID)
	if err != nil {
		return store.ProjectScope{}, err
	}
	return requestProjectScope(wf.ProjectID)
}

func (s *Server) workflowForCanaryDeployment(ctx context.Context, workflowID string) (*domain.Workflow, error) {
	wf, err := s.store.GetWorkflow(ctx, workflowID)
	if err != nil {
		return nil, huma.Error404NotFound("workflow not found")
	}
	if wf == nil {
		return nil, huma.Error404NotFound("workflow not found")
	}
	if err := requireProjectMatch(ctx, wf.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow not found")
	}
	return wf, nil
}
