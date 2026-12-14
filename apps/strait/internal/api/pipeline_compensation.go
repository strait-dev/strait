package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
)

type pipelineCompensationRunStore interface {
	CreateCompensationRun(ctx context.Context, run *domain.CompensationRun) error
	MarkCompensationRunStarted(ctx context.Context, id, jobRunID string, startedAt time.Time) error
}

type CompensatePipelineRunInput struct {
	PipelineRunID string `path:"pipelineRunID"`
}

type CompensatePipelineRunOutput struct {
	Body *pipelines.CompensationPlan
}

func (s *Server) handleCompensatePipelineRun(ctx context.Context, input *CompensatePipelineRunInput) (*CompensatePipelineRunOutput, error) {
	wfRun, err := s.ownedPipelineRunToAct(ctx, input.PipelineRunID)
	if err != nil {
		return nil, err
	}

	if err := pipelines.ValidateCompensationRequest(wfRun); err != nil {
		pipelines.RecordPipelineCompensation(ctx, wordSkipped)
		return nil, huma.Error400BadRequest(err.Error())
	}

	scope, err := requestProjectScope(wfRun.ProjectID)
	if err != nil {
		return nil, err
	}
	plan, err := s.planCompensation(ctx, scope, wfRun)
	if err != nil {
		return nil, err
	}

	compensationRuns, jobRuns, err := buildManualCompensationRuns(wfRun, plan)
	if err != nil {
		pipelines.RecordPipelineCompensation(ctx, fieldFailure)
		return nil, internalError("failed to build compensation jobs", err)
	}

	if err := s.startCompensation(ctx, scope, wfRun, compensationRuns); err != nil {
		pipelines.RecordPipelineCompensation(ctx, fieldFailure)
		return nil, internalError("failed to start compensation", err)
	}

	if err := s.enqueueCompensationRuns(ctx, scope, wfRun, compensationRuns, jobRuns); err != nil {
		return nil, err
	}
	pipelines.RecordPipelineCompensation(ctx, fieldSuccess)

	s.emitAuditEvent(ctx, domain.AuditActionPipelineRunCompensated, "pipeline_run", wfRun.ID, map[string]any{
		fieldPipelineID:     wfRun.PipelineID,
		fieldPreviousStatus: string(wfRun.Status),
		"plan_steps":        len(plan.Steps),
	})

	return &CompensatePipelineRunOutput{Body: plan}, nil
}

// planCompensation is what undoes the run's finished steps.
func (s *Server) planCompensation(ctx context.Context, scope store.ProjectScope, wfRun *domain.PipelineRun) (*pipelines.CompensationPlan, error) {
	steps, err := s.pipelineStore().ListStepsByPipelineVersionScoped(ctx, scope, wfRun.PipelineID, wfRun.PipelineVersion)
	if err != nil {
		pipelines.RecordPipelineCompensation(ctx, fieldFailure)
		return nil, internalError("failed to load pipeline steps", err)
	}

	stepRuns, err := s.pipelineRunStore().ListStepRunsByPipelineRunScoped(ctx, scope, wfRun.ID, 1000, nil)
	if err != nil {
		pipelines.RecordPipelineCompensation(ctx, fieldFailure)
		return nil, internalError("failed to load step runs", err)
	}

	plan, err := pipelines.BuildCompensationPlan(wfRun.ID, steps, stepRuns)
	if err != nil {
		pipelines.RecordPipelineCompensation(ctx, fieldFailure)
		return nil, internalError("failed to build compensation plan", err)
	}
	if plan == nil {
		pipelines.RecordPipelineCompensation(ctx, wordSkipped)
		return nil, huma.Error400BadRequest("no steps require compensation")
	}
	return plan, nil
}

// startCompensation moves the run to compensating and records its compensation
// runs in one transaction.
func (s *Server) startCompensation(ctx context.Context, scope store.ProjectScope, wfRun *domain.PipelineRun, compensationRuns []domain.CompensationRun) error {
	return s.runInTx(ctx, func(txStore APIStore) error {
		if err := txStore.UpdatePipelineRunStatusScoped(ctx, scope, wfRun.ID, wfRun.Status, domain.WfStatusCompensating, map[string]any{
			fieldError: "compensation triggered manually",
		}); err != nil {
			return fmt.Errorf("start compensation: %w", err)
		}
		compStore, ok := txStore.(pipelineCompensationRunStore)
		if !ok {
			return nil
		}
		for i := range compensationRuns {
			if err := compStore.CreateCompensationRun(ctx, &compensationRuns[i]); err != nil {
				return fmt.Errorf("create compensation run %s: %w", compensationRuns[i].StepRef, err)
			}
		}
		return nil
	})
}

func (s *Server) enqueueCompensationRuns(ctx context.Context, scope store.ProjectScope, wfRun *domain.PipelineRun, compensationRuns []domain.CompensationRun, jobRuns []*domain.JobRun) error {
	fail := func(reason, message string, err error) error {
		pipelines.RecordPipelineCompensation(ctx, fieldFailure)
		_ = s.pipelineRunStore().UpdatePipelineRunStatusScoped(ctx, scope, wfRun.ID, domain.WfStatusCompensating, domain.WfStatusCompensationFailed, map[string]any{
			fieldError: reason,
		})
		return internalError(message, err)
	}
	for i := range jobRuns {
		if err := queue.EnqueueWithRetry(ctx, s.queue, jobRuns[i], queue.DefaultInternalEnqueueRetryConfig()); err != nil {
			return fail("failed to enqueue compensation job for step "+compensationRuns[i].StepRef, "failed to enqueue compensation job", err)
		}
		if compStore, ok := s.store.(pipelineCompensationRunStore); ok {
			if err := compStore.MarkCompensationRunStarted(ctx, compensationRuns[i].ID, jobRuns[i].ID, time.Now()); err != nil {
				return fail("failed to persist compensation job for step "+compensationRuns[i].StepRef, "failed to persist compensation job", err)
			}
		}
	}
	return nil
}

func buildManualCompensationRuns(wfRun *domain.PipelineRun, plan *pipelines.CompensationPlan) ([]domain.CompensationRun, []*domain.JobRun, error) {
	if wfRun == nil || plan == nil || len(plan.Steps) == 0 {
		return nil, nil, errors.New("empty compensation plan")
	}
	compensationRuns := make([]domain.CompensationRun, 0, len(plan.Steps))
	jobRuns := make([]*domain.JobRun, 0, len(plan.Steps))
	for _, step := range plan.Steps {
		compensationRunID := uuid.Must(uuid.NewV7()).String()
		jobRunID := uuid.Must(uuid.NewV7()).String()
		input, err := compensationJobPayload(wfRun.ID, step)
		if err != nil {
			return nil, nil, err
		}
		compensationRuns = append(compensationRuns, domain.CompensationRun{
			ID:                compensationRunID,
			PipelineRunID:     wfRun.ID,
			StepRunID:         step.StepRunID,
			StepRef:           step.StepRef,
			CompensationJobID: step.CompensationJobID,
			JobRunID:          jobRunID,
			Status:            domain.CompensationPending,
			Input:             input,
		})
		// The job is not read here: the insert pins its version, queue and mode.
		job := &domain.Job{ID: step.CompensationJobID, ProjectID: wfRun.ProjectID}
		jobRuns = append(jobRuns, runs.NewRun(job, runs.Spec{
			Run: domain.JobRun{
				ID:                  jobRunID,
				Tags:                wfRun.Tags,
				Payload:             input,
				TriggeredBy:         domain.TriggerPipeline,
				TimeoutSecsOverride: step.TimeoutSecs,
				CreatedBy:           "system:pipeline-compensation",
				Metadata: map[string]string{
					domain.RunMetadataCompensationRunID:         compensationRunID,
					domain.RunMetadataCompensationPipelineRunID: wfRun.ID,
					domain.RunMetadataCompensationStepRef:       step.StepRef,
				},
			},
		}))
	}
	return compensationRuns, jobRuns, nil
}

func compensationJobPayload(pipelineRunID string, step pipelines.CompensationStep) (json.RawMessage, error) {
	payload := map[string]any{
		fieldPipelineRunID:     pipelineRunID,
		"step_run_id":          step.StepRunID,
		fieldStepRef:           step.StepRef,
		"compensation_job_id":  step.CompensationJobID,
		"original_step_output": step.OriginalOutput,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal compensation payload: %w", err)
	}
	return raw, nil
}

type GetCompensationPlanInput struct {
	PipelineRunID string `path:"pipelineRunID"`
}

type GetCompensationPlanOutput struct {
	Body *pipelines.CompensationPlan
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

	stepRuns, err := s.visibleStepRuns(ctx, wfRun.ProjectID, wfRun.ID, 1000, nil)
	if err != nil {
		return nil, internalError("failed to load step runs", err)
	}

	plan, err := pipelines.BuildCompensationPlan(wfRun.ID, steps, stepRuns)
	if err != nil {
		return nil, internalError("failed to build compensation plan", err)
	}
	if plan == nil {
		return nil, huma.Error404NotFound("no compensation plan available")
	}

	return &GetCompensationPlanOutput{Body: plan}, nil
}
