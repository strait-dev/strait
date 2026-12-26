package rest

import (
	"context"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

// pipelineUndoStore reads what the undo of a pipeline run did, or would do.
type pipelineUndoStore interface {
	ListUndoSteps(ctx context.Context, scope store.TenantScope, pipelineRunID string) ([]domain.CompensationRun, error)
	ListUndoStepWork(ctx context.Context, scope store.TenantScope, pipelineRunID string) ([]store.UndoStepWork, error)
}

type UndoRunInput struct {
	RunID string `path:"run_id"`
}

// handleUndoRun starts the undo of a run. The plan is made once no step of the run is
// under way, so the answer is the run and not the plan.
func (s *Server) handleUndoRun(ctx context.Context, input *UndoRunInput) (*GetRunOutput, error) {
	wfRun, err := s.pipelineRunToChange(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	if s.pipelineCallback == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline callback unavailable")
	}
	if !wfRun.Status.Undoable() {
		return nil, invalidRunStatus(domain.RunStateName(wfRun.Status), "undo")
	}
	if err := pipelines.CheckUndoRequest(wfRun); err != nil {
		return nil, huma.Error409Conflict(err.Error())
	}
	_, err = s.pipelineCallback.UndoPipelineRun(ctx, wfRun.ID)
	if err != nil {
		return nil, internalError("failed to start the undo of the pipeline run", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionPipelineRunCompensated, resourcePipelineRun, wfRun.ID, map[string]any{
		fieldPipelineID:     wfRun.PipelineID,
		fieldPreviousStatus: string(wfRun.Status),
	})
	answer, err := s.runAgain(ctx, wfRun.ID)
	if err != nil {
		return nil, err
	}
	return &GetRunOutput{Body: answer}, nil
}

type GetRunUndoPlanInput struct {
	RunID string `path:"run_id"`
}

type GetRunUndoPlanOutput struct {
	Body *pipelines.UndoPlan
}

func (s *Server) handleGetRunUndoPlan(ctx context.Context, input *GetRunUndoPlanInput) (*GetRunUndoPlanOutput, error) {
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
	visible, err := requestScopeIn(ctx, wfRun.ProjectID)
	if err != nil {
		return nil, err
	}
	saved, err := s.pipelineRunStore().ListUndoSteps(ctx, visible, wfRun.ID)
	if err != nil {
		return nil, internalError("failed to load the undo of the pipeline run", err)
	}
	if len(saved) > 0 {
		plan, err := pipelines.SavedUndoPlan(wfRun, steps, saved)
		if err != nil {
			return nil, internalError("failed to read the undo of the pipeline run", err)
		}
		return &GetRunUndoPlanOutput{Body: plan}, nil
	}

	work, err := s.pipelineRunStore().ListUndoStepWork(ctx, visible, wfRun.ID)
	if err != nil {
		return nil, internalError("failed to load step runs", err)
	}
	plan := pipelines.NewUndoPlan(wfRun, steps, work)
	if len(plan.Steps) == 0 && wfRun.UndoState == domain.UndoNone {
		return nil, huma.Error404NotFound("no compensation plan available")
	}
	return &GetRunUndoPlanOutput{Body: plan}, nil
}
