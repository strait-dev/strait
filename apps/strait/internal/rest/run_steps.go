package rest

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/store"
)

// RunStep is one step of a run: of the graph of a pipeline, or one that the code of a workflow saved.
type RunStep struct {
	ID         string           `json:"id" doc:"The id of the step of a pipeline run, or the key of the step of a workflow run."`
	RunID      string           `json:"run_id"`
	StepRef    string           `json:"step_ref" doc:"The name of the step."`
	Status     string           `json:"status"`
	Attempt    int              `json:"attempt"`
	Error      string           `json:"error,omitempty"`
	Output     json.RawMessage  `json:"output,omitempty"`
	OutputRef  *domain.ValueRef `json:"output_ref,omitempty" doc:"In place of output for a value that is kept in object storage."`
	Pipeline   *RunPipelineStep `json:"pipeline,omitempty" doc:"What only a step of a pipeline run has."`
	Workflow   *RunWorkflowStep `json:"workflow,omitempty" doc:"What only a step of a workflow run has."`
	CreatedAt  *time.Time       `json:"created_at,omitempty" doc:"Absent for a step of a workflow run, which is saved once it has started."`
	StartedAt  *time.Time       `json:"started_at,omitempty" doc:"When the first try of the step began, or when its wait opened."`
	FinishedAt *time.Time       `json:"finished_at,omitempty" doc:"When the step completed or failed for good. Absent for a step that has not ended, and for one that waited for parallel branches."`
}

// RunPipelineStep is what only a step of a pipeline run has.
type RunPipelineStep struct {
	PipelineStepID string  `json:"pipeline_step_id"`
	JobRunID       *string `json:"job_run_id" doc:"The run that does the step, or null."`
	DepsCompleted  int     `json:"deps_completed"`
	DepsRequired   int     `json:"deps_required"`
}

// RunWorkflowStep is what only a step of a workflow run has.
type RunWorkflowStep struct {
	Kind       string          `json:"kind" doc:"What the step is, such as run, sleep or wait."`
	Branch     string          `json:"branch,omitempty" doc:"The parallel branch the step is in."`
	Counter    int             `json:"counter" doc:"Tells the steps of one name apart, in the order the code reached them."`
	DecidedBy  string          `json:"decided_by,omitempty"`
	TimedOut   bool            `json:"timed_out"`
	ChildRunID *string         `json:"child_run_id" doc:"The run that the step started, or null."`
	Error      json.RawMessage `json:"error,omitempty" doc:"The error the step was saved with."`
	NextTryAt  *time.Time      `json:"next_try_at,omitempty" doc:"When a failed step with tries left runs again."`
	WaitUntil  *time.Time      `json:"wait_until,omitempty" doc:"When an open sleep ends, or an open wait times out."`
}

func pipelineRunStep(step *domain.PipelineStepRun) RunStep {
	return RunStep{
		ID: step.ID, RunID: step.PipelineRunID, StepRef: step.StepRef, Status: string(step.Status), Attempt: step.Attempt,
		Error: step.Error, Output: step.Output, OutputRef: step.OutputRef,
		CreatedAt: &step.CreatedAt, StartedAt: step.StartedAt, FinishedAt: step.FinishedAt,
		Pipeline: &RunPipelineStep{
			PipelineStepID: step.PipelineStepID, JobRunID: lo.EmptyableToPtr(step.JobRunID),
			DepsCompleted: step.DepsCompleted, DepsRequired: step.DepsRequired,
		},
	}
}

func workflowRunStep(runID string, row *store.JournalRow, times store.WorkflowStepTimes) (RunStep, error) {
	step := RunStep{
		ID: hex.EncodeToString(row.Key[:]), RunID: runID, StepRef: row.Name, Status: row.State, Attempt: row.Attempt, Output: row.Result,
		StartedAt: times.StartedAt, FinishedAt: times.FinishedAt,
		Workflow: &RunWorkflowStep{
			Kind: row.Type, Branch: row.Branch, Counter: row.Counter, DecidedBy: row.DecidedBy, TimedOut: row.TimedOut,
			ChildRunID: lo.EmptyableToPtr(row.ChildRunID), Error: row.Error,
			NextTryAt: times.NextTryAt, WaitUntil: times.WaitUntil,
		},
	}
	if len(row.ResultRef) > 0 {
		if err := json.Unmarshal(row.ResultRef, &step.OutputRef); err != nil {
			return RunStep{}, internalError("failed to read the result of a step", err)
		}
	}
	return step, nil
}

// ListRunStepsInput names the run and the page of its steps.
type ListRunStepsInput struct {
	RunID  string `path:"run_id"`
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

// ListRunStepsOutput is one page of steps.
type ListRunStepsOutput struct {
	Body Page[RunStep]
}

func (s *Server) handleListRunSteps(ctx context.Context, input *ListRunStepsInput) (*ListRunStepsOutput, error) {
	run, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	switch run.Kind {
	case domain.RunKindPipeline:
		steps, err := s.visibleStepRuns(ctx, run.ProjectID, run.ID, limit+1, cursor)
		if err != nil {
			return nil, internalError("failed to list the steps of the run", err)
		}
		page := lo.Map(steps, func(step domain.PipelineStepRun, _ int) RunStep { return pipelineRunStep(&step) })
		return &ListRunStepsOutput{Body: paginatedResult(page, limit, func(step RunStep) string {
			return rowCursor(lo.FromPtr(step.CreatedAt), step.ID)
		})}, nil
	case domain.RunKindWorkflow:
		page, err := s.workflowRunSteps(ctx, run, limit, cursor)
		if err != nil {
			return nil, err
		}
		return &ListRunStepsOutput{Body: page}, nil
	default:
		return &ListRunStepsOutput{Body: wholeList([]RunStep(nil))}, nil
	}
}

// maxStepPageBytes bounds the results that one page of the steps of a workflow run reads.
const maxStepPageBytes = 4 << 20

// workflowJournalReader reads the saved steps of a workflow run, in the order of their keys, and their times.
type workflowJournalReader interface {
	ReadWorkflowJournal(ctx context.Context, scope store.ProjectScope, runID string, after uuid.UUID, maxBytes int) (store.JournalPage, error)
	ReadWorkflowStepTimes(ctx context.Context, scope store.ProjectScope, runID string, keys []uuid.UUID) (map[uuid.UUID]store.WorkflowStepTimes, error)
}

var _ workflowJournalReader = (*store.Queries)(nil)

func (s *Server) workflowRunSteps(ctx context.Context, run *domain.Run, limit int, cursor *domain.PageCursor) (Page[RunStep], error) {
	journal, ok := s.store.(workflowJournalReader)
	if !ok {
		return Page[RunStep]{}, huma.Error503ServiceUnavailable("workflow runs are not served here")
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return Page[RunStep]{}, err
	}
	var after uuid.UUID
	if cursor != nil {
		if after, err = uuid.Parse(cursor.ID); err != nil {
			return Page[RunStep]{}, huma.Error400BadRequest("invalid cursor format")
		}
	}
	saved, err := journal.ReadWorkflowJournal(ctx, scope, run.ID, after, maxStepPageBytes)
	if err != nil {
		return Page[RunStep]{}, internalError("failed to list the steps of the run", err)
	}
	rows := saved.Rows[:min(limit, len(saved.Rows))]
	times, err := journal.ReadWorkflowStepTimes(ctx, scope, run.ID, lo.Map(rows, func(row store.JournalRow, _ int) uuid.UUID { return row.Key }))
	if err != nil {
		return Page[RunStep]{}, internalError("failed to list the times of the steps of the run", err)
	}
	page := Page[RunStep]{Data: make([]RunStep, 0, len(rows))}
	for i := range rows {
		step, err := workflowRunStep(run.ID, &rows[i], times[rows[i].Key])
		if err != nil {
			return Page[RunStep]{}, err
		}
		page.Data = append(page.Data, step)
	}
	if len(rows) > 0 && (len(saved.Rows) > len(rows) || saved.Next != nil) {
		page.HasMore = true
		page.NextCursor = new(rowCursor(time.Time{}, page.Data[len(page.Data)-1].ID))
	}
	return page, nil
}

// RunTimeline is when the parts of a run ran.
type RunTimeline struct {
	RunID                string                `json:"run_id"`
	Kind                 domain.RunKind        `json:"kind" enum:"job,pipeline,workflow"`
	Status               domain.RunStateName   `json:"status"`
	StartedAt            *time.Time            `json:"started_at,omitempty"`
	FinishedAt           *time.Time            `json:"finished_at,omitempty"`
	TotalMs              int64                 `json:"total_ms"`
	ExpectedCompletionAt *time.Time            `json:"expected_completion_at,omitempty" doc:"When a running pipeline run should end. Absent when nothing tells."`
	Steps                []domain.TimelineStep `json:"steps" doc:"The steps of a pipeline run. Empty for a run of another kind."`
}

type GetRunTimelineInput struct {
	RunID string `path:"run_id"`
}

type GetRunTimelineOutput struct{ Body RunTimeline }

func (s *Server) handleGetRunTimeline(ctx context.Context, input *GetRunTimelineInput) (*GetRunTimelineOutput, error) {
	run, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	timeline := RunTimeline{
		RunID: run.ID, Kind: run.Kind, Status: run.Status, StartedAt: run.StartedAt, FinishedAt: run.FinishedAt,
		TotalMs: elapsedMillis(run.StartedAt, run.FinishedAt, now), Steps: []domain.TimelineStep{},
	}
	if run.Kind != domain.RunKindPipeline {
		return &GetRunTimelineOutput{Body: timeline}, nil
	}
	steps, err := s.visibleStepRuns(ctx, run.ProjectID, run.ID, maxGraphStepRuns, nil)
	if err != nil {
		return nil, internalError("failed to list the steps of the run", err)
	}
	timeline.Steps = pipelineTimelineSteps(steps, now)
	if timeline.ExpectedCompletionAt, err = s.expectedCompletion(ctx, pipelineRunOf(run)); err != nil {
		return nil, internalError("failed to estimate the run", err)
	}
	return &GetRunTimelineOutput{Body: timeline}, nil
}
