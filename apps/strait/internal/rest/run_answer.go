package rest

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/store"
)

// Run is a run of any kind as the API shows it. What only one kind has is in the block named by that kind.
type Run struct {
	ID            string               `json:"id"`
	Kind          domain.RunKind       `json:"kind" enum:"job,pipeline,workflow"`
	Target        RunTarget            `json:"target"`
	ProjectID     string               `json:"project_id"`
	EnvironmentID string               `json:"environment_id,omitempty" doc:"The environment the run is in. Absent for a run of the whole project."`
	Status        domain.RunStateName  `json:"status" enum:"scheduled,queued,running,waiting,paused,completed,failed,timed_out,expired,canceled,dead_letter"`
	FailureReason domain.FailureReason `json:"failure_reason,omitempty" enum:"job_error,system_error,crash,non_retryable,unreachable,code_changed"`
	Error         string               `json:"error,omitempty"`

	ParentRunID   *string `json:"parent_run_id" doc:"The run that started this one, also the pipeline run whose step it is. Null when no run did."`
	ReplayOfRunID *string `json:"replay_of_run_id" doc:"The run that this one replays, or null."`
	ScheduleID    *string `json:"schedule_id" doc:"The schedule that started the run, or null. It stays when the schedule is deleted."`
	ScheduleName  string  `json:"schedule_name,omitempty"`
	TriggeredBy   string  `json:"triggered_by"`
	CreatedBy     string  `json:"created_by,omitempty"`

	Tags     map[string]string `json:"tags,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
	// Labels are read for one pipeline run and are in no list.
	Labels  map[string]string `json:"labels,omitempty" doc:"The labels of a pipeline run. Only the answer about one run has them."`
	TraceID string            `json:"trace_id,omitempty" doc:"W3C trace id of the run. Every call Strait makes for the run carries it in traceparent. Absent when the run started with no trace."`

	CreatedAt     time.Time  `json:"created_at"`
	ScheduledAt   *time.Time `json:"scheduled_at,omitempty"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	FinishedAt    *time.Time `json:"finished_at,omitempty"`
	DeadlineAt    *time.Time `json:"deadline_at,omitempty" doc:"When the run times out. The time spans retries and waits."`
	ExpiresAt     *time.Time `json:"expires_at,omitempty" doc:"A run that is still queued then ends expired."`
	NextRetryAt   *time.Time `json:"next_retry_at,omitempty"`
	RetryingSince *time.Time `json:"retrying_since,omitempty" doc:"When the first attempt that failed started."`
	HeartbeatAt   *time.Time `json:"heartbeat_at,omitempty"`

	// The fields from here on come from the calls Strait makes for the run, so a pipeline run has none of them.
	Attempt             int                  `json:"attempt,omitempty" doc:"The number of the attempt, from 1. Absent for a pipeline run."`
	MaxAttempts         int                  `json:"max_attempts,omitempty"`
	DispatchMode        domain.ExecutionMode `json:"dispatch_mode,omitempty" enum:"http,worker"`
	QueueName           string               `json:"queue_name,omitempty"`
	Priority            int                  `json:"priority,omitempty" doc:"Absent for a run of priority 0."`
	ConcurrencyKey      string               `json:"concurrency_key,omitempty"`
	IdempotencyKey      string               `json:"idempotency_key,omitempty"`
	BatchID             string               `json:"bulk_operation_id,omitempty"`
	TimeoutSecsOverride int                  `json:"timeout_secs_override,omitempty" doc:"The time one attempt may take, in place of that of the job."`
	DebugMode           bool                 `json:"debug_mode,omitempty"`

	Payload       json.RawMessage        `json:"payload,omitempty"`
	PayloadRef    *domain.ValueRef       `json:"payload_ref,omitempty" doc:"In place of payload for a value that is kept in object storage."`
	Result        json.RawMessage        `json:"result,omitempty"`
	ResultRef     *domain.ValueRef       `json:"result_ref,omitempty" doc:"In place of result for a value that is kept in object storage."`
	DeclaredError *domain.DeclaredError  `json:"declared_error,omitempty" doc:"The typed error that your code ended the last attempt with."`
	DispatchTrace *domain.ExecutionTrace `json:"dispatch_trace,omitempty" doc:"How long each part of the last call took."`

	Job      *RunJobBlock      `json:"job,omitempty" doc:"What only a run of a job has."`
	Pipeline *RunPipelineBlock `json:"pipeline,omitempty" doc:"What only a run of a pipeline has."`
}

// RunTarget is what a run executes, and the version it is pinned to.
type RunTarget struct {
	Kind        domain.RunKind `json:"kind" enum:"job,pipeline,workflow"`
	ID          string         `json:"id" doc:"The id of the job, the pipeline or the workflow."`
	Version     int            `json:"version,omitempty" doc:"The number of the version of a job or a pipeline."`
	VersionID   string         `json:"version_id,omitempty"`
	CodeVersion string         `json:"code_version,omitempty" doc:"The name you gave the version of a workflow."`
}

// RunJobBlock is what only a run of a job has.
type RunJobBlock struct {
	PipelineStepRunID  *string `json:"pipeline_step_run_id" doc:"The step of the pipeline run in parent_run_id that the run does, or null."`
	ContinuedFromRunID *string `json:"continued_from_run_id" doc:"The run that this one goes on from, or null."`
	LineageDepth       int     `json:"lineage_depth" doc:"How many runs after the first of its lineage the run is."`
}

// RunPipelineBlock is what only a run of a pipeline has.
type RunPipelineBlock struct {
	UndoStatus           *domain.UndoState     `json:"undo_status" enum:"running,done,failed" doc:"How far the undo of the run is, or null when it has none."`
	WaitsForUndoOf       *string               `json:"waits_for_undo_of" doc:"The run whose undo has to end before this replay starts, or null."`
	StepOverrides        []domain.StepOverride `json:"step_overrides"`
	MaxParallelSteps     int                   `json:"max_parallel_steps,omitempty"`
	ExpectedCompletionAt *time.Time            `json:"expected_completion_at,omitempty" doc:"When a running run should end. Absent when nothing tells."`
	ParentStepRunID      *string               `json:"parent_step_run_id" doc:"The step of the pipeline run in parent_run_id that started this one, or null."`
}

// runValueFields are what only the answer about one run has.
var runValueFields = []string{"$schema", "payload", "result", "dispatch_trace", "labels"}

// RunSummary is a run in a list: a Run without its payload, its result and its dispatch trace. The lists do not read
// those columns, so the fields are empty and left out of the JSON.
type RunSummary Run

// Schema documents a Run without the fields that a list leaves out.
func (RunSummary) Schema(r huma.Registry) *huma.Schema {
	summary := *r.SchemaFromRef(r.Schema(reflect.TypeFor[Run](), true, "Run").Ref)
	summary.Properties = maps.Clone(summary.Properties)
	for _, field := range runValueFields {
		delete(summary.Properties, field)
	}
	return &summary
}

// runAnswer is the run as the API shows it.
func runAnswer(run *domain.Run) *Run {
	out := &Run{
		ID: run.ID, Kind: run.Kind, ProjectID: run.ProjectID, EnvironmentID: run.EnvironmentID,
		Target: RunTarget{
			Kind: run.Target.Kind, ID: run.Target.ID, Version: run.Target.Version, VersionID: run.Target.VersionID,
			CodeVersion: run.Target.CodeVersion,
		},
		Status: run.Status, FailureReason: run.FailureReason, Error: run.Error,
		ParentRunID: lo.EmptyableToPtr(run.ParentRunID), ReplayOfRunID: lo.EmptyableToPtr(run.ReplayOfRunID),
		ScheduleID: lo.EmptyableToPtr(run.ScheduleID), ScheduleName: run.ScheduleName,
		TriggeredBy: run.TriggeredBy, CreatedBy: run.CreatedBy,
		Tags: run.Tags, Metadata: run.Metadata, TraceID: run.TraceID,
		CreatedAt: run.CreatedAt, ScheduledAt: run.ScheduledAt, StartedAt: run.StartedAt, FinishedAt: run.FinishedAt,
		DeadlineAt: run.DeadlineAt, Payload: run.Payload, PayloadRef: run.PayloadRef,
	}
	if call := run.Call; call != nil {
		out.setCall(call)
	}
	if run.Kind == domain.RunKindJob && run.Call != nil {
		out.Job = &RunJobBlock{
			PipelineStepRunID:  lo.EmptyableToPtr(run.Call.PipelineStepRunID),
			ContinuedFromRunID: lo.EmptyableToPtr(run.Call.ContinuedFromRunID),
			LineageDepth:       run.Call.LineageDepth,
		}
	}
	if pipeline := run.Pipeline; pipeline != nil {
		out.Pipeline = &RunPipelineBlock{
			UndoStatus: lo.EmptyableToPtr(pipeline.UndoStatus), WaitsForUndoOf: lo.EmptyableToPtr(pipeline.WaitsForUndoOf),
			StepOverrides:    lo.CoalesceSliceOrEmpty(pipeline.StepOverrides),
			MaxParallelSteps: pipeline.MaxParallelSteps, ExpectedCompletionAt: pipeline.ExpectedCompletionAt,
			ParentStepRunID: lo.EmptyableToPtr(pipeline.ParentStepRunID),
		}
	}
	return out
}

func (r *Run) setCall(call *domain.RunCall) {
	r.Attempt, r.MaxAttempts, r.DispatchMode, r.QueueName = call.Attempt, call.MaxAttempts, call.DispatchMode, call.QueueName
	r.Priority, r.ConcurrencyKey, r.IdempotencyKey, r.BatchID = call.Priority, call.ConcurrencyKey, call.IdempotencyKey, call.BatchID
	r.ExpiresAt, r.NextRetryAt, r.RetryingSince, r.HeartbeatAt = call.ExpiresAt, call.NextRetryAt, call.RetryingSince, call.HeartbeatAt
	r.Result, r.ResultRef, r.DeclaredError = call.Result, call.ResultRef, call.DeclaredError
	r.DebugMode, r.TimeoutSecsOverride, r.DispatchTrace = call.DebugMode, call.TimeoutSecsOverride, call.ExecutionTrace
}

// callRun is a row of the reads that know only runs Strait makes calls for, as a run of kind.
func callRun(row *domain.JobRun, kind domain.RunKind) *domain.Run {
	return &domain.Run{
		ID: row.ID, Kind: kind, ProjectID: row.ProjectID,
		Target: domain.RunTarget{Kind: kind, ID: row.JobID, Version: row.JobVersion, VersionID: row.JobVersionID},
		Status: row.Status, FailureReason: row.FailureReason, Error: row.Error,
		ParentRunID: row.ParentRunID, ReplayOfRunID: row.ReplayOfRunID, ScheduleID: row.ScheduleID, ScheduleName: row.ScheduleName,
		TriggeredBy: row.TriggeredBy, CreatedBy: row.CreatedBy, Tags: row.Tags, Metadata: row.Metadata, TraceID: row.TraceID,
		Payload: row.Payload, PayloadRef: row.PayloadRef,
		CreatedAt: row.CreatedAt, ScheduledAt: row.ScheduledAt, StartedAt: row.StartedAt, FinishedAt: row.FinishedAt,
		DeadlineAt: row.DeadlineAt,
		Call: &domain.RunCall{
			Attempt: row.Attempt, MaxAttempts: row.MaxAttempts, DispatchMode: row.ExecutionMode, QueueName: row.QueueName,
			Priority: row.Priority, ConcurrencyKey: row.ConcurrencyKey, IdempotencyKey: row.IdempotencyKey, BatchID: row.BatchID,
			ExpiresAt: row.ExpiresAt, NextRetryAt: row.NextRetryAt, RetryingSince: row.RetryingSince, HeartbeatAt: row.HeartbeatAt,
			Result: row.Result, ResultRef: row.ResultRef, DeclaredError: row.DeclaredError,
			PipelineStepRunID: row.PipelineStepRunID, ContinuedFromRunID: row.ContinuationOf, LineageDepth: row.LineageDepth,
			DebugMode: row.DebugMode, TimeoutSecsOverride: row.TimeoutSecsOverride, ExecutionTrace: row.ExecutionTrace,
		},
	}
}

// runPage is paginatedResult for runs read with limit+1.
func runPage(list []domain.Run, limit int) Page[RunSummary] {
	summaries := lo.Map(list, func(run domain.Run, _ int) RunSummary { return RunSummary(*runAnswer(&run)) })
	return paginatedResult(summaries, limit, func(run RunSummary) string { return rowCursor(run.CreatedAt, run.ID) })
}

// callRunPage is runPage for rows of the reads that do not say the kind of a run.
func (s *Server) callRunPage(ctx context.Context, rows []domain.JobRun, limit int) (Page[RunSummary], error) {
	kinds, err := s.kindsOf(ctx, rows)
	if err != nil {
		return Page[RunSummary]{}, err
	}
	return runPage(lo.Map(rows, func(row domain.JobRun, _ int) domain.Run { return *callRun(&row, kinds[row.ID]) }), limit), nil
}

// kindsOf reads the kind of each row. The read of many leaves out a hidden dead letter, which is in a list only for a
// caller that may bring it back, so that one is asked for by itself.
func (s *Server) kindsOf(ctx context.Context, rows []domain.JobRun) (map[string]domain.RunKind, error) {
	kinds := make(map[string]domain.RunKind, len(rows))
	for projectID, ofProject := range lo.GroupBy(rows, func(row domain.JobRun) string { return row.ProjectID }) {
		scope, err := requestScopeIn(ctx, projectID)
		if err != nil {
			return nil, err
		}
		found, err := s.anyRunStore().GetRunKinds(ctx, scope, lo.Map(ofProject, func(row domain.JobRun, _ int) string { return row.ID }))
		if err != nil {
			return nil, internalError("failed to read the kinds of runs", err)
		}
		for i := range ofProject {
			id := ofProject[i].ID
			kind, ok := found[id]
			if !ok {
				if kind, err = s.kindOfHidden(ctx, scope, id); err != nil {
					return nil, err
				}
			}
			kinds[id] = kind
		}
	}
	return kinds, nil
}

func (s *Server) kindOfHidden(ctx context.Context, scope store.TenantScope, runID string) (domain.RunKind, error) {
	workflow, err := s.anyRunStore().IsWorkflowRun(ctx, scope, runID)
	if err != nil && !errors.Is(err, store.ErrRunNotFound) {
		return "", internalError("failed to read the kind of a run", err)
	}
	return lo.Ternary(workflow, domain.RunKindWorkflow, domain.RunKindJob), nil
}
