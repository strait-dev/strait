package rest

import (
	"context"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

type GetRunDebugViewInput struct {
	RunID string `path:"run_id"`
}

type GetRunDebugViewOutput struct {
	Body *pipelines.DebugView
}

func (s *Server) handleGetRunDebugView(ctx context.Context, input *GetRunDebugViewInput) (*GetRunDebugViewOutput, error) {
	wfRun, err := s.pipelineRunToRead(ctx, input.RunID)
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
	visible, err := requestScopeIn(ctx, wfRun.ProjectID)
	if err != nil {
		return nil, err
	}
	decisions, err := s.pipelineRunStore().ListPipelineStepDecisions(ctx, visible, wfRun.ID, "", "", maxGraphStepRuns, nil)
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

	return &GetRunDebugViewOutput{Body: view}, nil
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

type CompareRunsInput struct {
	RunID     string `path:"run_id"`
	WithRunID string `query:"with_run_id" required:"true" doc:"The other run, also of a pipeline."`
}

type CompareRunsOutput struct {
	Body *pipelines.RunComparison
}

func (s *Server) handleCompareRuns(ctx context.Context, input *CompareRunsInput) (*CompareRunsOutput, error) {
	runA, err := s.pipelineRunToRead(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	runB, err := s.pipelineRunToRead(ctx, input.WithRunID)
	if err != nil {
		return nil, err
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
	return &CompareRunsOutput{Body: comp}, nil
}
