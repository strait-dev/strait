package api

import (
	"context"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

type GetPipelineRunDebugInput struct {
	PipelineRunID string `path:"pipelineRunID"`
}

type GetPipelineRunDebugOutput struct {
	Body *pipelines.DebugView
}

func (s *Server) handleGetPipelineRunDebug(ctx context.Context, input *GetPipelineRunDebugInput) (*GetPipelineRunDebugOutput, error) {
	wfRun, err := s.ownedPipelineRun(ctx, input.PipelineRunID)
	if err != nil {
		return nil, err
	}

	scope, err := requestProjectScope(wfRun.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.pipelineStore().ListStepsByPipelineVersionScoped(ctx, scope, wfRun.PipelineID, wfRun.PipelineVersion)
	if err != nil {
		return nil, internalError("failed to load pipeline steps", err)
	}

	stepRuns, err := s.visibleStepRuns(ctx, wfRun.ProjectID, wfRun.ID, maxGraphStepRuns, nil)
	if err != nil {
		return nil, internalError("failed to load step runs", err)
	}
	costs, err := s.stepRunCosts(ctx, scope, stepRuns)
	if err != nil {
		return nil, internalError("failed to load step costs", err)
	}
	decisions, err := s.pipelineRunStore().ListPipelineStepDecisions(ctx, wfRun.ID, "", "", maxGraphStepRuns, nil)
	if err != nil {
		return nil, internalError("failed to load step decisions", err)
	}

	view, err := pipelines.BuildDebugView(wfRun, steps, stepRuns, decisions, costs)
	if err != nil {
		return nil, internalError("failed to build debug view", err)
	}
	if view.ExpectedCompletionAt, err = s.expectedCompletion(ctx, wfRun); err != nil {
		return nil, internalError("failed to estimate pipeline run", err)
	}

	return &GetPipelineRunDebugOutput{Body: view}, nil
}

// stepRunCosts is the recorded cost of each step run whose job run has one.
func (s *Server) stepRunCosts(ctx context.Context, scope store.ProjectScope, stepRuns []domain.PipelineStepRun) (map[string]int64, error) {
	stepRunOf := make(map[string]string, len(stepRuns))
	for i := range stepRuns {
		if stepRuns[i].JobRunID != "" {
			stepRunOf[stepRuns[i].JobRunID] = stepRuns[i].ID
		}
	}
	if len(stepRunOf) == 0 {
		return nil, nil //nolint:nilnil // no step has run a job; reading a nil map is safe
	}
	byRun, err := s.pipelineRunStore().ListRunCostsScoped(ctx, scope, lo.Keys(stepRunOf))
	if err != nil {
		return nil, err
	}
	return lo.MapKeys(byRun, func(_ int64, runID string) string { return stepRunOf[runID] }), nil
}

type ComparePipelineRunsInput struct {
	PipelineRunID string `path:"pipelineRunID"`
	OtherRunID    string `path:"otherRunID"`
}

type ComparePipelineRunsOutput struct {
	Body *pipelines.RunComparison
}

func (s *Server) handleComparePipelineRuns(ctx context.Context, input *ComparePipelineRunsInput) (*ComparePipelineRunsOutput, error) {
	runA, err := s.findPipelineRun(ctx, input.PipelineRunID)
	if err != nil {
		return nil, lookupError(err, store.ErrPipelineRunNotFound, "pipeline run A not found", "failed to get pipeline run")
	}
	if err := s.requirePipelineRunReadAccess(ctx, runA.ID); err != nil {
		return nil, err
	}

	runB, err := s.findPipelineRun(ctx, input.OtherRunID)
	if err != nil {
		return nil, lookupError(err, store.ErrPipelineRunNotFound, "pipeline run B not found", "failed to get pipeline run")
	}
	if err := s.requirePipelineRunReadAccess(ctx, runB.ID); err != nil {
		return nil, err
	}
	// The route's gate has checked run A; run B comes from the path too.
	if err := s.startTargets().CheckPipelineRunRead(ctx, accessActor(ctx), runB); err != nil {
		return nil, startEnvironmentError(err, "pipeline run B not found")
	}

	stepsA, err := s.visibleStepRuns(ctx, runA.ProjectID, runA.ID, maxGraphStepRuns, nil)
	if err != nil {
		return nil, internalError("failed to load step runs for run A", err)
	}

	stepsB, err := s.visibleStepRuns(ctx, runB.ProjectID, runB.ID, maxGraphStepRuns, nil)
	if err != nil {
		return nil, internalError("failed to load step runs for run B", err)
	}

	comp := pipelines.CompareRuns(runA, stepsA, runB, stepsB)
	return &ComparePipelineRunsOutput{Body: comp}, nil
}

func (s *Server) requirePipelineRunReadAccess(ctx context.Context, pipelineRunID string) error {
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
	actions, err := s.policyStore().GetResourcePoliciesScoped(ctx, scope, "pipeline_run", pipelineRunID, actorID)
	if err != nil || !domain.HasScope(actions, domain.ScopeRunsRead) {
		return huma.Error403Forbidden("insufficient permissions: requires " + domain.ScopeRunsRead)
	}
	return nil
}
