package api

import (
	"context"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflow"
)

type upsertWorkflowPolicyRequest struct {
	MaxFanOut                int      `json:"max_fan_out"`
	MaxDepth                 int      `json:"max_depth"`
	ForbiddenStepTypes       []string `json:"forbidden_step_types"`
	RequireApprovalForDeploy bool     `json:"require_approval_for_deploy"`
}

type UpsertWorkflowPolicyInput struct {
	ProjectID string `path:"projectID"`
	Body      upsertWorkflowPolicyRequest
}

type UpsertWorkflowPolicyOutput struct {
	Body *domain.WorkflowPolicy
}

func (s *Server) handleUpsertWorkflowPolicy(ctx context.Context, input *UpsertWorkflowPolicyInput) (*UpsertWorkflowPolicyOutput, error) {
	if err := requireProjectMatch(ctx, input.ProjectID); err != nil {
		return nil, huma.Error404NotFound("not found")
	}
	if actorType := actorTypeFromContext(ctx); (actorType == fieldAPIKey || actorType == string(access.KindMachine)) && !isInternalCaller(ctx) {
		return nil, huma.Error403Forbidden("workflow policy changes require an operator or user context")
	}
	if !isInternalCaller(ctx) && !s.hasProjectPermission(ctx, domain.ScopeRBACManage) {
		return nil, huma.Error403Forbidden("workflow policy changes require rbac:manage")
	}
	policy := &domain.WorkflowPolicy{
		ProjectID:                input.ProjectID,
		MaxFanOut:                input.Body.MaxFanOut,
		MaxDepth:                 input.Body.MaxDepth,
		ForbiddenStepTypes:       input.Body.ForbiddenStepTypes,
		RequireApprovalForDeploy: input.Body.RequireApprovalForDeploy,
	}
	if err := s.store.UpsertWorkflowPolicy(ctx, policy); err != nil {
		return nil, internalError("failed to save workflow policy", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionWorkflowPolicyUpserted, "workflow_policy", input.ProjectID, map[string]any{
		fieldProjectID:                input.ProjectID,
		"max_fan_out":                 input.Body.MaxFanOut,
		"max_depth":                   input.Body.MaxDepth,
		"forbidden_step_types":        input.Body.ForbiddenStepTypes,
		"require_approval_for_deploy": input.Body.RequireApprovalForDeploy,
	})
	return &UpsertWorkflowPolicyOutput{Body: policy}, nil
}

type GetWorkflowPolicyInput struct {
	ProjectID string `path:"projectID"`
}

type GetWorkflowPolicyOutput struct {
	Body *domain.WorkflowPolicy
}

func (s *Server) handleGetWorkflowPolicy(ctx context.Context, input *GetWorkflowPolicyInput) (*GetWorkflowPolicyOutput, error) {
	if err := requireProjectMatch(ctx, input.ProjectID); err != nil {
		return nil, huma.Error404NotFound("not found")
	}
	scope, err := requestProjectScope(input.ProjectID)
	if err != nil {
		return nil, err
	}
	policy, err := s.store.GetWorkflowPolicyByProjectScoped(ctx, scope)
	if err != nil {
		return nil, internalError("failed to get workflow policy", err)
	}
	if policy == nil {
		return nil, huma.Error404NotFound("workflow policy not found")
	}
	return &GetWorkflowPolicyOutput{Body: policy}, nil
}

type SimulateWorkflowInput struct {
	WorkflowID string `path:"workflowID"`
}

type SimulateWorkflowOutput struct {
	Body map[string]any
}

func (s *Server) handleSimulateWorkflow(ctx context.Context, input *SimulateWorkflowInput) (*SimulateWorkflowOutput, error) {
	wf, err := s.tenantWorkflow(ctx, input.WorkflowID)
	if err != nil {
		return nil, lookupError(err, store.ErrWorkflowNotFound, "workflow not found", "failed to get workflow")
	}

	if err := requireProjectMatch(ctx, wf.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow not found")
	}

	scope, err := requestProjectScope(wf.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.store.ListStepsByWorkflowVersionScoped(ctx, scope, input.WorkflowID, wf.Version)
	if err != nil {
		return nil, internalError("failed to load workflow steps", err)
	}
	order := workflow.PlanOrder(steps)

	return &SimulateWorkflowOutput{
		Body: map[string]any{fieldWorkflowID: input.WorkflowID, fieldVersion: wf.Version, "predicted_order": order, fieldStepCount: len(order)},
	}, nil
}
