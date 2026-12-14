package api

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

// pipelineUndoStore reads what the undo of a pipeline run did, or would do.
type pipelineUndoStore interface {
	ListUndoSteps(ctx context.Context, scope store.ProjectScope, pipelineRunID string) ([]domain.CompensationRun, error)
	ListUndoStepWork(ctx context.Context, scope store.ProjectScope, pipelineRunID string) ([]store.UndoStepWork, error)
}

type CompensatePipelineRunInput struct {
	PipelineRunID string `path:"pipelineRunID"`
}

type CompensatePipelineRunOutput struct {
	Body *domain.PipelineRun
}

// handleCompensatePipelineRun starts the undo of a run. The plan is made once no step of the run is
// under way, so the answer is the run and not the plan.
func (s *Server) handleCompensatePipelineRun(ctx context.Context, input *CompensatePipelineRunInput) (*CompensatePipelineRunOutput, error) {
	wfRun, err := s.ownedPipelineRunToAct(ctx, input.PipelineRunID)
	if err != nil {
		return nil, err
	}
	if s.pipelineCallback == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline callback unavailable")
	}
	if err := pipelines.CheckUndoRequest(wfRun); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	undone, err := s.pipelineCallback.UndoPipelineRun(ctx, wfRun.ID)
	if errors.Is(err, domain.ErrUndoRefused) {
		return nil, huma.Error409Conflict(err.Error())
	}
	if err != nil {
		return nil, internalError("failed to start the undo of the pipeline run", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionPipelineRunCompensated, "pipeline_run", wfRun.ID, map[string]any{
		fieldPipelineID:     wfRun.PipelineID,
		fieldPreviousStatus: string(wfRun.Status),
	})
	return &CompensatePipelineRunOutput{Body: undone}, nil
}

type GetCompensationPlanInput struct {
	PipelineRunID string `path:"pipelineRunID"`
}

type GetCompensationPlanOutput struct {
	Body *pipelines.UndoPlan
}

func (s *Server) handleGetCompensationPlan(ctx context.Context, input *GetCompensationPlanInput) (*GetCompensationPlanOutput, error) {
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
	saved, err := s.pipelineRunStore().ListUndoSteps(ctx, scope, wfRun.ID)
	if err != nil {
		return nil, internalError("failed to load the undo of the pipeline run", err)
	}
	if len(saved) > 0 {
		plan, err := pipelines.SavedUndoPlan(wfRun, steps, saved)
		if err != nil {
			return nil, internalError("failed to read the undo of the pipeline run", err)
		}
		return &GetCompensationPlanOutput{Body: plan}, nil
	}

	work, err := s.pipelineRunStore().ListUndoStepWork(ctx, scope, wfRun.ID)
	if err != nil {
		return nil, internalError("failed to load step runs", err)
	}
	plan := pipelines.NewUndoPlan(wfRun, steps, work)
	if len(plan.Steps) == 0 && wfRun.UndoState == domain.UndoNone {
		return nil, huma.Error404NotFound("no compensation plan available")
	}
	return &GetCompensationPlanOutput{Body: plan}, nil
}
