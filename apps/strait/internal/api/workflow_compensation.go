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
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/workflow"
)

type workflowCompensationRunStore interface {
	CreateCompensationRun(ctx context.Context, run *domain.CompensationRun) error
	MarkCompensationRunStarted(ctx context.Context, id, jobRunID string, startedAt time.Time) error
}

type CompensateWorkflowRunInput struct {
	WorkflowRunID string `path:"workflowRunID"`
}

type CompensateWorkflowRunOutput struct {
	Body *workflow.CompensationPlan
}

func (s *Server) handleCompensateWorkflowRun(ctx context.Context, input *CompensateWorkflowRunInput) (*CompensateWorkflowRunOutput, error) {
	wfRun, err := s.tenantWorkflowRun(ctx, input.WorkflowRunID)
	if err != nil {
		return nil, lookupError(err, store.ErrWorkflowRunNotFound, "workflow run not found", "failed to get workflow run")
	}

	if err := requireProjectMatch(ctx, wfRun.ProjectID); err != nil {
		return nil, huma.Error404NotFound("workflow run not found")
	}
	if err := s.requireRunEnvironment(ctx, wfRun); err != nil {
		return nil, err
	}

	if err := workflow.ValidateCompensationRequest(wfRun); err != nil {
		workflow.RecordWorkflowCompensation(ctx, wordSkipped)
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
		workflow.RecordWorkflowCompensation(ctx, fieldFailure)
		return nil, internalError("failed to build compensation jobs", err)
	}

	if err := s.startCompensation(ctx, scope, wfRun, compensationRuns); err != nil {
		workflow.RecordWorkflowCompensation(ctx, fieldFailure)
		return nil, internalError("failed to start compensation", err)
	}

	if err := s.enqueueCompensationRuns(ctx, scope, wfRun, compensationRuns, jobRuns); err != nil {
		return nil, err
	}
	workflow.RecordWorkflowCompensation(ctx, fieldSuccess)

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowRunCompensated, "workflow_run", wfRun.ID, map[string]any{
		fieldWorkflowID:     wfRun.WorkflowID,
		fieldPreviousStatus: string(wfRun.Status),
		"plan_steps":        len(plan.Steps),
	})

	return &CompensateWorkflowRunOutput{Body: plan}, nil
}

// planCompensation is what undoes the run's finished steps.
func (s *Server) planCompensation(ctx context.Context, scope store.ProjectScope, wfRun *domain.WorkflowRun) (*workflow.CompensationPlan, error) {
	steps, err := s.store.ListStepsByWorkflowVersionScoped(ctx, scope, wfRun.WorkflowID, wfRun.WorkflowVersion)
	if err != nil {
		workflow.RecordWorkflowCompensation(ctx, fieldFailure)
		return nil, internalError("failed to load workflow steps", err)
	}

	stepRuns, err := s.store.ListStepRunsByWorkflowRunScoped(ctx, scope, wfRun.ID, 1000, nil)
	if err != nil {
		workflow.RecordWorkflowCompensation(ctx, fieldFailure)
		return nil, internalError("failed to load step runs", err)
	}

	plan, err := workflow.BuildCompensationPlan(wfRun.ID, steps, stepRuns)
	if err != nil {
		workflow.RecordWorkflowCompensation(ctx, fieldFailure)
		return nil, internalError("failed to build compensation plan", err)
	}
	if plan == nil {
		workflow.RecordWorkflowCompensation(ctx, wordSkipped)
		return nil, huma.Error400BadRequest("no steps require compensation")
	}
	return plan, nil
}

// startCompensation moves the run to compensating and records its compensation
// runs in one transaction.
func (s *Server) startCompensation(ctx context.Context, scope store.ProjectScope, wfRun *domain.WorkflowRun, compensationRuns []domain.CompensationRun) error {
	return s.runInTx(ctx, func(txStore APIStore) error {
		if err := txStore.UpdateWorkflowRunStatusScoped(ctx, scope, wfRun.ID, wfRun.Status, domain.WfStatusCompensating, map[string]any{
			fieldError: "compensation triggered manually",
		}); err != nil {
			return fmt.Errorf("start compensation: %w", err)
		}
		compStore, ok := txStore.(workflowCompensationRunStore)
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

func (s *Server) enqueueCompensationRuns(ctx context.Context, scope store.ProjectScope, wfRun *domain.WorkflowRun, compensationRuns []domain.CompensationRun, jobRuns []*domain.JobRun) error {
	fail := func(reason, message string, err error) error {
		workflow.RecordWorkflowCompensation(ctx, fieldFailure)
		_ = s.store.UpdateWorkflowRunStatusScoped(ctx, scope, wfRun.ID, domain.WfStatusCompensating, domain.WfStatusCompensationFailed, map[string]any{
			fieldError: reason,
		})
		return internalError(message, err)
	}
	for i := range jobRuns {
		if err := queue.EnqueueWithRetry(ctx, s.queue, jobRuns[i], queue.DefaultInternalEnqueueRetryConfig()); err != nil {
			return fail("failed to enqueue compensation job for step "+compensationRuns[i].StepRef, "failed to enqueue compensation job", err)
		}
		if compStore, ok := s.store.(workflowCompensationRunStore); ok {
			if err := compStore.MarkCompensationRunStarted(ctx, compensationRuns[i].ID, jobRuns[i].ID, time.Now()); err != nil {
				return fail("failed to persist compensation job for step "+compensationRuns[i].StepRef, "failed to persist compensation job", err)
			}
		}
	}
	return nil
}

func buildManualCompensationRuns(wfRun *domain.WorkflowRun, plan *workflow.CompensationPlan) ([]domain.CompensationRun, []*domain.JobRun, error) {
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
			WorkflowRunID:     wfRun.ID,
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
				TriggeredBy:         domain.TriggerWorkflow,
				TimeoutSecsOverride: step.TimeoutSecs,
				CreatedBy:           "system:workflow-compensation",
				Metadata: map[string]string{
					domain.RunMetadataCompensationRunID:         compensationRunID,
					domain.RunMetadataCompensationWorkflowRunID: wfRun.ID,
					domain.RunMetadataCompensationStepRef:       step.StepRef,
				},
			},
		}))
	}
	return compensationRuns, jobRuns, nil
}

func compensationJobPayload(workflowRunID string, step workflow.CompensationStep) (json.RawMessage, error) {
	payload := map[string]any{
		fieldWorkflowRunID:     workflowRunID,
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
	WorkflowRunID string `path:"workflowRunID"`
}

type GetCompensationPlanOutput struct {
	Body *workflow.CompensationPlan
}

func (s *Server) handleGetCompensationPlan(ctx context.Context, input *GetCompensationPlanInput) (*GetCompensationPlanOutput, error) {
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

	stepRuns, err := s.visibleStepRuns(ctx, wfRun.ProjectID, wfRun.ID, 1000, nil)
	if err != nil {
		return nil, internalError("failed to load step runs", err)
	}

	plan, err := workflow.BuildCompensationPlan(wfRun.ID, steps, stepRuns)
	if err != nil {
		return nil, internalError("failed to build compensation plan", err)
	}
	if plan == nil {
		return nil, huma.Error404NotFound("no compensation plan available")
	}

	return &GetCompensationPlanOutput{Body: plan}, nil
}
