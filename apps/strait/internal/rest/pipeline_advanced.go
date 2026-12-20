package rest

import (
	"context"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/access"
	"strait/internal/domain"
)

type upsertPipelinePolicyRequest struct {
	MaxFanOut                *int      `json:"max_fan_out,omitempty"`
	MaxDepth                 *int      `json:"max_depth,omitempty"`
	ForbiddenStepTypes       *[]string `json:"forbidden_step_types,omitempty"`
	RequireApprovalForDeploy *bool     `json:"require_approval_for_deploy,omitempty"`
}

type UpsertPipelinePolicyInput struct {
	Body upsertPipelinePolicyRequest
}

type UpsertPipelinePolicyOutput struct {
	Body *domain.PipelinePolicy
}

func (s *Server) handleUpsertPipelinePolicy(ctx context.Context, input *UpsertPipelinePolicyInput) (*UpsertPipelinePolicyOutput, error) {
	if err := requireProjectWideScope(ctx, "pipeline policies"); err != nil {
		return nil, err
	}
	if actorType := actorTypeFromContext(ctx); (actorType == fieldAPIKey || actorType == string(access.KindMachine)) && !isInternalCaller(ctx) {
		return nil, huma.Error403Forbidden("pipeline policy changes require an operator or user context")
	}
	if !isInternalCaller(ctx) && !s.hasProjectPermission(ctx, domain.PermissionRBACManage) {
		return nil, huma.Error403Forbidden("pipeline policy changes require rbac:manage")
	}
	projectID := projectIDFromContext(ctx)
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	policy, err := s.pipelineStore().GetPipelinePolicyByProjectScoped(ctx, scope)
	if err != nil {
		return nil, internalError("failed to get pipeline policy", err)
	}
	if policy == nil {
		policy = &domain.PipelinePolicy{ProjectID: projectID}
	}
	policy.MaxFanOut = lo.FromPtrOr(input.Body.MaxFanOut, policy.MaxFanOut)
	policy.MaxDepth = lo.FromPtrOr(input.Body.MaxDepth, policy.MaxDepth)
	policy.ForbiddenStepTypes = lo.FromPtrOr(input.Body.ForbiddenStepTypes, policy.ForbiddenStepTypes)
	policy.RequireApprovalForDeploy = lo.FromPtrOr(input.Body.RequireApprovalForDeploy, policy.RequireApprovalForDeploy)
	if err := s.pipelineStore().UpsertPipelinePolicy(ctx, policy); err != nil {
		return nil, internalError("failed to save pipeline policy", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionPipelinePolicyUpserted, "pipeline_policy", projectID, map[string]any{
		fieldProjectID:                projectID,
		"max_fan_out":                 policy.MaxFanOut,
		"max_depth":                   policy.MaxDepth,
		"forbidden_step_types":        policy.ForbiddenStepTypes,
		"require_approval_for_deploy": policy.RequireApprovalForDeploy,
	})
	return &UpsertPipelinePolicyOutput{Body: policy}, nil
}

type GetPipelinePolicyInput struct{}

type GetPipelinePolicyOutput struct {
	Body *domain.PipelinePolicy
}

func (s *Server) handleGetPipelinePolicy(ctx context.Context, _ *GetPipelinePolicyInput) (*GetPipelinePolicyOutput, error) {
	if err := requireProjectWideScope(ctx, "pipeline policies"); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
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
