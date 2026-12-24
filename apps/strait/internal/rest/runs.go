package rest

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// GetRunInput names the run to read.
type GetRunInput struct {
	RunID string `path:"run_id"`
}

// GetRunOutput is a run of any kind.
type GetRunOutput struct {
	Body *Run
}

func (s *Server) handleGetRun(ctx context.Context, input *GetRunInput) (*GetRunOutput, error) {
	run, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	answer, err := s.wholeRunAnswer(ctx, run)
	if err != nil {
		return nil, err
	}
	return &GetRunOutput{Body: answer}, nil
}

// wholeRunAnswer is the run with what only the answer about one run has.
func (s *Server) wholeRunAnswer(ctx context.Context, run *domain.Run) (*Run, error) {
	answer := runAnswer(run)
	if run.Kind != domain.RunKindPipeline {
		return answer, nil
	}
	expected, err := s.expectedCompletion(ctx, pipelineRunOf(run))
	if err != nil {
		return nil, internalError("failed to estimate the run", err)
	}
	answer.Pipeline.ExpectedCompletionAt = expected
	if answer.Labels, err = s.pipelineRunStore().ListPipelineRunLabels(ctx, run.ID); err != nil {
		return nil, internalError("failed to list the labels of the run", err)
	}
	return answer, nil
}

// pipelineRunOf is a run of a pipeline as the estimate of its end reads it.
func pipelineRunOf(run *domain.Run) *domain.PipelineRun {
	return &domain.PipelineRun{
		ID: run.ID, ProjectID: run.ProjectID, EnvironmentID: run.EnvironmentID, Status: domain.PipelineRunStatus(run.Status),
		PipelineID: run.Target.ID, PipelineVersion: run.Target.Version, CreatedAt: run.CreatedAt, StartedAt: run.StartedAt,
	}
}

// runAgain is the answer about a run that the request has just changed or made.
func (s *Server) runAgain(ctx context.Context, runID string) (*Run, error) {
	run, err := s.ownedRun(ctx, runID)
	if err != nil {
		return nil, internalError("failed to read the run again", err)
	}
	return s.wholeRunAnswer(ctx, run)
}

// ListRunsInput filters the list of the runs of the project.
type ListRunsInput struct {
	Kind            string   `query:"kind" enum:"job,pipeline,workflow"`
	TargetID        string   `query:"target_id" doc:"Lists only the runs of this job, pipeline or workflow. One of another project lists nothing."`
	ParentRunID     string   `query:"parent_run_id" doc:"Lists the runs that this run started, also the runs of the steps of a pipeline run."`
	ScheduleID      string   `query:"schedule_id" doc:"Lists only the runs that this schedule started."`
	TopLevel        bool     `query:"top_level" doc:"Lists only the runs that no other run started."`
	Status          string   `query:"status"`
	Statuses        []string `query:"statuses" doc:"Lists the runs in any of these states, with commas between them, such as failed,timed_out."`
	TagKey          string   `query:"tag_key"`
	TagValue        string   `query:"tag_value"`
	MetadataKey     string   `query:"metadata_key"`
	MetadataValue   string   `query:"metadata_value"`
	TriggeredBy     string   `query:"triggered_by"`
	BatchID         string   `query:"bulk_operation_id"`
	PayloadContains string   `query:"payload_contains"`
	DispatchMode    string   `query:"dispatch_mode"`
	FailureReason   string   `query:"failure_reason"`
	Limit           string   `query:"limit"`
	Cursor          string   `query:"cursor"`
}

// RunPageOutput is one page of runs.
type RunPageOutput struct {
	Body Page[RunSummary]
}

func (s *Server) handleListRuns(ctx context.Context, input *ListRunsInput) (*RunPageOutput, error) {
	filter, err := s.runFilter(input)
	if err != nil {
		return nil, err
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	list, err := s.anyRunStore().ListRunsOfAnyKind(ctx, scope, filter)
	if err != nil {
		return nil, internalError("failed to list runs", err)
	}
	return &RunPageOutput{Body: runPage(list, filter.Limit-1)}, nil
}

// UpdateRunRequest is the fields of a run that can change by hand.
type UpdateRunRequest struct {
	DebugMode *bool `json:"debug_mode,omitempty" doc:"A run in debug mode also stores the resource samples its code reports and an event for the start of each attempt."`
}

type UpdateRunInput struct {
	RunID string `path:"run_id"`
	Body  UpdateRunRequest
}

func (s *Server) handleUpdateRun(ctx context.Context, input *UpdateRunInput) (*GetRunOutput, error) {
	run, err := s.ownedRunOfKind(ctx, input.RunID, domain.RunKindJob, domain.RunKindWorkflow)
	if err != nil {
		return nil, err
	}
	if input.Body.DebugMode != nil {
		scope, err := requestTenantScope(ctx)
		if err != nil {
			return nil, err
		}
		if err := s.runStore().UpdateRunDebugMode(ctx, scope, run.ID, *input.Body.DebugMode); err != nil {
			return nil, lookupError(err, store.ErrRunNotFound, "run not found", "failed to update debug mode")
		}
		s.emitAuditEvent(ctx, domain.AuditActionRunDebugModeSet, resourceRun, run.ID, map[string]any{
			fieldEnabled: *input.Body.DebugMode,
		})
	}
	answer, err := s.runAgain(ctx, run.ID)
	if err != nil {
		return nil, err
	}
	return &GetRunOutput{Body: answer}, nil
}

// ListRunLineageInput is the typed input for listing run lineage.
type ListRunLineageInput struct {
	RunID  string `path:"run_id"`
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

func (s *Server) handleListRunLineage(ctx context.Context, input *ListRunLineageInput) (*RunPageOutput, error) {
	run, err := s.ownedRunOfKind(ctx, input.RunID, domain.RunKindJob, domain.RunKindWorkflow)
	if err != nil {
		return nil, err
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	scope, err := requestScopeIn(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}

	rows, err := s.runStore().ListRunLineageScoped(ctx, scope, run.ID, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list run lineage", err)
	}

	page, err := s.callRunPage(ctx, rows, limit)
	if err != nil {
		return nil, err
	}
	return &RunPageOutput{Body: page}, nil
}

// ResetIdempotencyKeyInput names the run whose key another run may take.
type ResetIdempotencyKeyInput struct {
	RunID string `path:"run_id"`
}

func (s *Server) handleResetIdempotencyKey(ctx context.Context, input *ResetIdempotencyKeyInput) (*struct{}, error) {
	run, err := s.ownedRunOfKind(ctx, input.RunID, domain.RunKindJob, domain.RunKindWorkflow)
	if err != nil {
		return nil, err
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	err = s.runStore().ResetRunIdempotencyKey(ctx, scope, run.ID)
	if errors.Is(err, store.ErrRunNotFound) {
		return nil, invalidRunStatus(run.Status, "reset_idempotency_key")
	}
	if err != nil {
		return nil, internalError("failed to reset idempotency key", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionRunIdempotencyKeyReset, resourceRun, run.ID, nil)
	return noBody[struct{}]()
}

// GetRunDependencyStatusInput is the typed input for getting run dependency status.
type GetRunDependencyStatusInput struct {
	RunID string `path:"run_id"`
}

// runDependencies are the jobs that a run waits for, and whether they let it start.
type runDependencies struct {
	RunID                 string                 `json:"run_id"`
	JobID                 string                 `json:"job_id"`
	Status                domain.RunStateName    `json:"status"`
	Dependencies          []domain.JobDependency `json:"dependencies"`
	DependenciesSatisfied bool                   `json:"dependencies_satisfied"`
}

// GetRunDependencyStatusOutput is the typed output for getting run dependency status.
type GetRunDependencyStatusOutput struct {
	Body runDependencies
}

func (s *Server) handleGetRunDependencyStatus(ctx context.Context, input *GetRunDependencyStatusInput) (*GetRunDependencyStatusOutput, error) {
	if _, err := s.ownedRunOfKind(ctx, input.RunID, domain.RunKindJob); err != nil {
		return nil, err
	}
	// What the dependencies hold a run to is in the row of a job run.
	run, err := s.tenantRun(ctx, input.RunID)
	if err != nil {
		return nil, lookupError(err, store.ErrRunNotFound, "run not found", "failed to get run")
	}

	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	deps, err := s.listCachedJobDependencies(ctx, scope, run.JobID, 1000)
	if err != nil {
		return nil, internalError("failed to list job dependencies", err)
	}

	satisfied, err := s.jobDependencyStore().AreJobDependenciesSatisfied(ctx, run)
	if err != nil {
		return nil, internalError("failed to evaluate dependencies", err)
	}

	return &GetRunDependencyStatusOutput{Body: runDependencies{
		RunID:                 run.ID,
		JobID:                 run.JobID,
		Status:                run.Status,
		Dependencies:          deps,
		DependenciesSatisfied: satisfied,
	}}, nil
}

// RescheduleRunRequest is the request body for rescheduling a run.
type RescheduleRunRequest struct {
	ScheduledAt time.Time       `json:"scheduled_at" validate:"required"`
	Payload     json.RawMessage `json:"payload,omitempty"`
}

// RescheduleRunInput is the typed input for rescheduling a run.
type RescheduleRunInput struct {
	RunID string `path:"run_id"`
	Body  RescheduleRunRequest
}

// RescheduleRunOutput is the typed output for rescheduling a run.
type RescheduleRunOutput struct {
	Body *Run
}

func (s *Server) handleRescheduleRun(ctx context.Context, input *RescheduleRunInput) (*RescheduleRunOutput, error) {
	req := input.Body
	if err := validatePayloadSize(req.Payload); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	run, err := s.ownedRunOfKind(ctx, input.RunID, domain.RunKindJob)
	if err != nil {
		return nil, err
	}
	if err := s.requireRunJobReach(ctx, run.Target.ID); err != nil {
		return nil, err
	}
	if err := validateTriggerScheduledAt(&req.ScheduledAt); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	if err := s.checkReschedulePayload(ctx, run, req.Payload); err != nil {
		return nil, err
	}

	scope, err := requestScopeIn(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.runStore().RescheduleRun(ctx, scope, input.RunID, req.ScheduledAt, req.Payload); err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, invalidRunStatus(run.Status, "reschedule")
		}
		return nil, internalError("failed to reschedule run", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunRescheduled, resourceRun, run.ID, map[string]any{
		fieldJobID:         run.Target.ID,
		"new_scheduled_at": req.ScheduledAt,
		"payload_changed":  len(req.Payload) > 0,
	})

	answer, err := s.runAgain(ctx, run.ID)
	if err != nil {
		return nil, err
	}
	return &RescheduleRunOutput{Body: answer}, nil
}
