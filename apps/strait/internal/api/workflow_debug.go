package api

import (
	"context"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflow"
)

type GetWorkflowRunDebugInput struct {
	WorkflowRunID string `path:"workflowRunID"`
}

type GetWorkflowRunDebugOutput struct {
	Body *workflow.DebugView
}

func (s *Server) handleGetWorkflowRunDebug(ctx context.Context, input *GetWorkflowRunDebugInput) (*GetWorkflowRunDebugOutput, error) {
	wfRun, err := s.tenantWorkflowRun(ctx, input.WorkflowRunID)
	if err != nil {
		return nil, lookupError(err, store.ErrWorkflowRunNotFound, "workflow run not found", "failed to get workflow run")
	}

	if err := requireProjectMatch(ctx, wfRun.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run not found")
	}

	scope, err := requestProjectScope(wfRun.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.store.ListStepsByWorkflowVersionScoped(ctx, scope, wfRun.WorkflowID, wfRun.WorkflowVersion)
	if err != nil {
		return nil, internalError("failed to load workflow steps", err)
	}

	stepRuns, err := s.store.ListStepRunsByWorkflowRunScoped(ctx, scope, wfRun.ID, 1000, nil)
	if err != nil {
		return nil, internalError("failed to load step runs", err)
	}

	view, err := workflow.BuildDebugView(wfRun, steps, stepRuns, nil)
	if err != nil {
		return nil, internalError("failed to build debug view", err)
	}

	return &GetWorkflowRunDebugOutput{Body: view}, nil
}

type CompareWorkflowRunsInput struct {
	WorkflowRunID string `path:"workflowRunID"`
	OtherRunID    string `path:"otherRunID"`
}

type CompareWorkflowRunsOutput struct {
	Body *workflow.RunComparison
}

func (s *Server) handleCompareWorkflowRuns(ctx context.Context, input *CompareWorkflowRunsInput) (*CompareWorkflowRunsOutput, error) {
	runA, err := s.tenantWorkflowRun(ctx, input.WorkflowRunID)
	if err != nil {
		return nil, lookupError(err, store.ErrWorkflowRunNotFound, "workflow run A not found", "failed to get workflow run")
	}

	if err := requireProjectMatch(ctx, runA.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run A not found")
	}
	if err := s.requireWorkflowRunReadAccess(ctx, runA.ID); err != nil {
		return nil, err
	}

	runB, err := s.tenantWorkflowRun(ctx, input.OtherRunID)
	if err != nil {
		return nil, lookupError(err, store.ErrWorkflowRunNotFound, "workflow run B not found", "failed to get workflow run")
	}

	if err := requireProjectMatch(ctx, runB.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run B not found")
	}
	if err := s.requireWorkflowRunReadAccess(ctx, runB.ID); err != nil {
		return nil, err
	}
	// The route's gate has checked run A; run B comes from the path too.
	if err := s.startTargets().CheckWorkflowRunRead(ctx, accessActor(ctx), runB); err != nil {
		return nil, startEnvironmentError(err, "workflow run B not found")
	}

	scopeA, err := requestProjectScope(runA.ProjectID)
	if err != nil {
		return nil, err
	}
	scopeB, err := requestProjectScope(runB.ProjectID)
	if err != nil {
		return nil, err
	}
	stepsA, err := s.store.ListStepRunsByWorkflowRunScoped(ctx, scopeA, runA.ID, 1000, nil)
	if err != nil {
		return nil, internalError("failed to load step runs for run A", err)
	}

	stepsB, err := s.store.ListStepRunsByWorkflowRunScoped(ctx, scopeB, runB.ID, 1000, nil)
	if err != nil {
		return nil, internalError("failed to load step runs for run B", err)
	}

	comp := workflow.CompareRuns(runA, stepsA, runB, stepsB)
	return &CompareWorkflowRunsOutput{Body: comp}, nil
}

func (s *Server) requireWorkflowRunReadAccess(ctx context.Context, workflowRunID string) error {
	if s.hasProjectPermission(ctx, domain.ScopeRunsRead) {
		return nil
	}
	if actorTypeFromContext(ctx) != "user" {
		return huma.Error403Forbidden("insufficient permissions: requires " + domain.ScopeRunsRead)
	}
	projectID := projectIDFromContext(ctx)
	actorID := actorFromContext(ctx)
	if projectID == "" || actorID == "" {
		return huma.Error403Forbidden("missing project or actor context")
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return err
	}
	actions, err := s.store.GetResourcePoliciesScoped(ctx, scope, "workflow_run", workflowRunID, actorID)
	if err != nil || !domain.HasScope(actions, domain.ScopeRunsRead) {
		return huma.Error403Forbidden("insufficient permissions: requires " + domain.ScopeRunsRead)
	}
	return nil
}
