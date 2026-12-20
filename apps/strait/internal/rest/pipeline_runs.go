package rest

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

// What only a run of a pipeline has: the graph of its steps, why each step did or did not run, and the changes of one
// step. The routes refuse a run of another kind with not_supported_for_kind.

// pipelineRunToRead returns the run of the path to a caller that may read it.
func (s *Server) pipelineRunToRead(ctx context.Context, id string) (*domain.PipelineRun, error) {
	run, err := s.ownedRunOfKind(ctx, id, domain.RunKindPipeline)
	if err != nil {
		return nil, err
	}
	pipelineRun, err := s.findPipelineRun(ctx, run.ID)
	if err != nil {
		return nil, lookupError(err, store.ErrPipelineRunNotFound, "run not found", "failed to get run")
	}
	return pipelineRun, nil
}

// pipelineRunToChange is pipelineRunToRead for a handler that changes the run: a key of one environment is also refused
// a run that starts jobs elsewhere.
func (s *Server) pipelineRunToChange(ctx context.Context, id string) (*domain.PipelineRun, error) {
	run, err := s.pipelineRunToRead(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := s.requireRunEnvironment(ctx, run); err != nil {
		return nil, err
	}
	return run, nil
}

type skipStepRequest struct {
	Reason string `json:"reason,omitempty"`
}

type forceCompleteStepRequest struct {
	Result json.RawMessage `json:"result,omitempty"`
}

// RunStepOutput is the step after a change of it.
type RunStepOutput struct{ Body RunStep }

// stepActionError answers a failed skip or force-complete: what the
// step does not allow is the caller's to know, and anything else is ours.
func stepActionError(failed string, err error) error {
	if refused, ok := errors.AsType[*pipelines.StepRefusedError](err); ok {
		return huma.Error400BadRequest(refused.Error())
	}
	return internalError(failed, err)
}

type SkipRunStepInput struct {
	RunID   string          `path:"run_id"`
	StepRef string          `path:"step_ref"`
	Body    skipStepRequest `json:"body"`
}

func (s *Server) handleSkipRunStep(ctx context.Context, input *SkipRunStepInput) (*RunStepOutput, error) {
	if s.pipelineCallback == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline callback unavailable")
	}

	run, err := s.pipelineRunToChange(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}

	if err := s.pipelineCallback.SkipStep(ctx, run.ID, input.StepRef, input.Body.Reason, actorFromContext(ctx)); err != nil {
		return nil, stepActionError("failed to skip pipeline step", err)
	}

	stepRun, err := s.stepRunAnswer(ctx, scope, run.ProjectID, run.ID, input.StepRef)
	if err != nil {
		return nil, err
	}

	s.emitAuditEvent(ctx, domain.AuditActionPipelineStepSkipped, "pipeline_step", stepRun.ID, map[string]any{
		fieldPipelineRunID: run.ID,
		fieldStepRef:       input.StepRef,
		fieldReason:        input.Body.Reason,
	})

	return &RunStepOutput{Body: pipelineRunStep(stepRun)}, nil
}

// stepRunAnswer is the step run as the answer to a change of it, without the values of a hidden run.
func (s *Server) stepRunAnswer(ctx context.Context, scope store.ProjectScope, projectID, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
	stepRun, err := s.pipelineRunStore().GetStepRunByPipelineRunAndRefScoped(ctx, scope, pipelineRunID, stepRef)
	if err != nil {
		return nil, internalError("failed to fetch pipeline step run", err)
	}
	shown := []domain.PipelineStepRun{*stepRun}
	if err := s.hideStepValues(ctx, projectID, shown); err != nil {
		return nil, err
	}
	return &shown[0], nil
}

type ForceCompleteRunStepInput struct {
	RunID   string                   `path:"run_id"`
	StepRef string                   `path:"step_ref"`
	Body    forceCompleteStepRequest `json:"body"`
}

func (s *Server) handleForceCompleteRunStep(ctx context.Context, input *ForceCompleteRunStepInput) (*RunStepOutput, error) {
	if s.pipelineCallback == nil {
		return nil, huma.Error503ServiceUnavailable("pipeline callback unavailable")
	}

	run, err := s.pipelineRunToChange(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}

	if err := s.pipelineCallback.ForceCompleteStep(ctx, run.ID, input.StepRef, input.Body.Result); err != nil {
		return nil, stepActionError("failed to force-complete pipeline step", err)
	}

	stepRun, err := s.stepRunAnswer(ctx, scope, run.ProjectID, run.ID, input.StepRef)
	if err != nil {
		return nil, err
	}

	s.emitAuditEvent(ctx, domain.AuditActionPipelineStepForceCompleted, "pipeline_step", stepRun.ID, map[string]any{
		fieldPipelineRunID: run.ID,
		fieldStepRef:       input.StepRef,
	})

	return &RunStepOutput{Body: pipelineRunStep(stepRun)}, nil
}

type pipelineRunGraphNode struct {
	StepRef    string                  `json:"step_ref"`
	Type       domain.PipelineStepType `json:"type"`
	Status     domain.StepRunStatus    `json:"status"`
	DependsOn  []string                `json:"depends_on,omitempty"`
	Attempt    int                     `json:"attempt"`
	StartedAt  *time.Time              `json:"started_at,omitempty"`
	FinishedAt *time.Time              `json:"finished_at,omitempty"`
	DurationMS int64                   `json:"duration_ms,omitempty"`
}

type GetRunGraphInput struct {
	RunID string `path:"run_id"`
}

// RunGraph is the steps of a pipeline run as a graph.
type RunGraph struct {
	RunID                   string                 `json:"run_id"`
	PipelineID              string                 `json:"pipeline_id"`
	Version                 int                    `json:"version"`
	Nodes                   []pipelineRunGraphNode `json:"nodes"`
	Edges                   []map[string]string    `json:"edges"`
	Roots                   []string               `json:"roots" doc:"The steps that no step precedes."`
	Runnable                []string               `json:"runnable" doc:"The steps that are ready to run."`
	CriticalPath            []string               `json:"critical_path"`
	CriticalPathEstimateMS  int64                  `json:"critical_path_estimate_ms"`
	CriticalPathRemainingMS int64                  `json:"critical_path_remaining_ms"`
}

type GetRunGraphOutput struct{ Body RunGraph }

// maxGraphStepRuns is the most step runs one graph or retry answer reads.
const maxGraphStepRuns = 10000

func (s *Server) handleGetRunGraph(ctx context.Context, input *GetRunGraphInput) (*GetRunGraphOutput, error) {
	run, err := s.pipelineRunToRead(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	steps, err := s.pipelineStore().ListStepsByPipelineVersionScoped(ctx, scope, run.PipelineID, run.PipelineVersion)
	if err != nil {
		return nil, internalError("failed to list pipeline steps", err)
	}
	stepRuns, err := s.visibleStepRuns(ctx, run.ProjectID, run.ID, maxGraphStepRuns, nil)
	if err != nil {
		return nil, internalError("failed to list step runs", err)
	}

	runByRef := make(map[string]domain.PipelineStepRun, len(stepRuns))
	for i := range stepRuns {
		sr := &stepRuns[i]
		runByRef[sr.StepRef] = *sr
	}

	now := time.Now()
	nodes, edges, roots, runnable := pipelineRunGraph(steps, runByRef, now)
	criticalPath, estimatedDurationMS, estimatedRemainingMS := estimatePipelineCriticalPath(steps, runByRef, now)

	return &GetRunGraphOutput{Body: RunGraph{
		RunID: run.ID, PipelineID: run.PipelineID, Version: run.PipelineVersion,
		Nodes: nodes, Edges: edges, Roots: roots, Runnable: runnable,
		CriticalPath: lo.CoalesceSliceOrEmpty(criticalPath), CriticalPathEstimateMS: estimatedDurationMS, CriticalPathRemainingMS: estimatedRemainingMS,
	}}, nil
}

// pipelineRunGraph is the run's steps as nodes and edges, with the steps nothing
// precedes and those ready to run.
func pipelineRunGraph(steps []domain.PipelineStep, runByRef map[string]domain.PipelineStepRun, now time.Time) (nodes []pipelineRunGraphNode, edges []map[string]string, roots, runnable []string) {
	nodes = make([]pipelineRunGraphNode, 0, len(steps))
	edges = make([]map[string]string, 0)
	roots = make([]string, 0)
	runnable = make([]string, 0)
	for i := range steps {
		st := &steps[i]
		sr := runByRef[st.StepRef]
		nodes = append(nodes, pipelineRunNode(st, sr, now))
		if len(st.DependsOn) == 0 {
			roots = append(roots, st.StepRef)
		}
		if sr.Status == domain.StepPending || sr.Status == domain.StepWaiting {
			if sr.DepsRequired == sr.DepsCompleted {
				runnable = append(runnable, st.StepRef)
			}
		}
		for _, dep := range st.DependsOn {
			edges = append(edges, map[string]string{fieldFrom: dep, "to": st.StepRef})
		}
	}
	sort.Strings(roots)
	sort.Strings(runnable)
	return nodes, edges, roots, runnable
}

func pipelineRunNode(st *domain.PipelineStep, sr domain.PipelineStepRun, now time.Time) pipelineRunGraphNode {
	node := pipelineRunGraphNode{StepRef: st.StepRef, Type: st.StepType, Status: sr.Status, DependsOn: st.DependsOn, Attempt: sr.Attempt}
	node.StartedAt, node.FinishedAt = sr.StartedAt, sr.FinishedAt
	node.DurationMS = elapsedMillis(sr.StartedAt, sr.FinishedAt, now)
	return node
}

type ListRunStepDecisionsInput struct {
	RunID        string `path:"run_id"`
	StepRef      string `query:"step_ref"`
	DecisionType string `query:"decision_type"`
	Limit        string `query:"limit"`
	Cursor       string `query:"cursor"`
}
type ListRunStepDecisionsOutput struct {
	Body Page[domain.PipelineStepDecision]
}

func (s *Server) handleListRunStepDecisions(ctx context.Context, input *ListRunStepDecisionsInput) (*ListRunStepDecisionsOutput, error) {
	run, err := s.pipelineRunToRead(ctx, input.RunID)
	if err != nil {
		return nil, err
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	visible, err := requestScopeIn(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}
	decisions, err := s.pipelineRunStore().ListPipelineStepDecisions(ctx, visible, run.ID, input.StepRef, input.DecisionType, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list pipeline decisions", err)
	}
	return &ListRunStepDecisionsOutput{Body: paginatedResult(decisions, limit, func(d domain.PipelineStepDecision) string {
		return rowCursor(d.CreatedAt, d.ID)
	})}, nil
}
