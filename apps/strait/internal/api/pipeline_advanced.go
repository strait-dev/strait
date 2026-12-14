package api

import (
	"context"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/pipelines"
)

type upsertPipelinePolicyRequest struct {
	MaxFanOut                int      `json:"max_fan_out"`
	MaxDepth                 int      `json:"max_depth"`
	ForbiddenStepTypes       []string `json:"forbidden_step_types"`
	RequireApprovalForDeploy bool     `json:"require_approval_for_deploy"`
}

type UpsertPipelinePolicyInput struct {
	ProjectID string `path:"projectID"`
	Body      upsertPipelinePolicyRequest
}

type UpsertPipelinePolicyOutput struct {
	Body *domain.PipelinePolicy
}

func (s *Server) handleUpsertPipelinePolicy(ctx context.Context, input *UpsertPipelinePolicyInput) (*UpsertPipelinePolicyOutput, error) {
	if err := requireProjectMatch(ctx, input.ProjectID); err != nil {
		return nil, huma.Error404NotFound("not found")
	}
	if actorType := actorTypeFromContext(ctx); (actorType == fieldAPIKey || actorType == string(access.KindMachine)) && !isInternalCaller(ctx) {
		return nil, huma.Error403Forbidden("pipeline policy changes require an operator or user context")
	}
	if !isInternalCaller(ctx) && !s.hasProjectPermission(ctx, domain.ScopeRBACManage) {
		return nil, huma.Error403Forbidden("pipeline policy changes require rbac:manage")
	}
	policy := &domain.PipelinePolicy{
		ProjectID:                input.ProjectID,
		MaxFanOut:                input.Body.MaxFanOut,
		MaxDepth:                 input.Body.MaxDepth,
		ForbiddenStepTypes:       input.Body.ForbiddenStepTypes,
		RequireApprovalForDeploy: input.Body.RequireApprovalForDeploy,
	}
	if err := s.pipelineStore().UpsertPipelinePolicy(ctx, policy); err != nil {
		return nil, internalError("failed to save pipeline policy", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionPipelinePolicyUpserted, "pipeline_policy", input.ProjectID, map[string]any{
		fieldProjectID:                input.ProjectID,
		"max_fan_out":                 input.Body.MaxFanOut,
		"max_depth":                   input.Body.MaxDepth,
		"forbidden_step_types":        input.Body.ForbiddenStepTypes,
		"require_approval_for_deploy": input.Body.RequireApprovalForDeploy,
	})
	return &UpsertPipelinePolicyOutput{Body: policy}, nil
}

type GetPipelinePolicyInput struct {
	ProjectID string `path:"projectID"`
}

type GetPipelinePolicyOutput struct {
	Body *domain.PipelinePolicy
}

func (s *Server) handleGetPipelinePolicy(ctx context.Context, input *GetPipelinePolicyInput) (*GetPipelinePolicyOutput, error) {
	if err := requireProjectMatch(ctx, input.ProjectID); err != nil {
		return nil, huma.Error404NotFound("not found")
	}
	scope, err := requestProjectScope(input.ProjectID)
	if err != nil {
		return nil, err
	}
	policy, err := s.pipelineStore().GetPipelinePolicyByProjectScoped(ctx, scope)
	if err != nil {
		return nil, internalError("failed to get pipeline policy", err)
	}
	if policy == nil {
		return nil, huma.Error404NotFound("pipeline policy not found")
	}
	return &GetPipelinePolicyOutput{Body: policy}, nil
}

type SimulatePipelineInput struct {
	PipelineID string `path:"pipelineID"`
}

type SimulatePipelineOutput struct {
	Body map[string]any
}

func (s *Server) handleSimulatePipeline(ctx context.Context, input *SimulatePipelineInput) (*SimulatePipelineOutput, error) {
	wf, err := s.ownedPipeline(ctx, input.PipelineID)
	if err != nil {
		return nil, err
	}

	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.pipelineStore().ListStepsByPipelineVersionScoped(ctx, scope, input.PipelineID, wf.Version)
	if err != nil {
		return nil, internalError("failed to load pipeline steps", err)
	}
	order := pipelines.PlanOrder(steps)

	return &SimulatePipelineOutput{
		Body: map[string]any{fieldPipelineID: input.PipelineID, fieldVersion: wf.Version, "predicted_order": order, fieldStepCount: len(order)},
	}, nil
}
