package pipelines

import (
	"context"
	"fmt"
	"time"

	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// The engine writes a pipeline run and its step runs under the project of the
// run, so a write binds that project around its statement and a row of another
// project is never reached, whichever scope the loop that called the engine
// runs under.

func projectScopeOf(projectID string) (storepkg.ProjectScope, error) {
	scope, err := storepkg.NewProjectScope(projectID)
	if err != nil {
		return storepkg.ProjectScope{}, fmt.Errorf("pipeline write scope: %w", err)
	}
	return scope, nil
}

// scope is the project of the run, for the reads the engine makes about it.
func (wc *wfCtx) scope() (storepkg.ProjectScope, error) {
	return projectScopeOf(wc.run.ProjectID)
}

func (e *PipelineEngine) setStepRunStatus(ctx context.Context, projectID, id string, status domain.StepRunStatus, fields map[string]any) error {
	scope, err := projectScopeOf(projectID)
	if err != nil {
		return err
	}
	return e.store.UpdateStepRunStatusScoped(ctx, scope, id, status, fields)
}

func (s *StepCallback) setStepRunStatus(ctx context.Context, projectID, id string, status domain.StepRunStatus, fields map[string]any) error {
	scope, err := projectScopeOf(projectID)
	if err != nil {
		return err
	}
	return s.store.UpdateStepRunStatusScoped(ctx, scope, id, status, fields)
}

func (s *StepCallback) setPipelineRunStatus(ctx context.Context, projectID, id string, from, to domain.PipelineRunStatus, fields map[string]any) error {
	scope, err := projectScopeOf(projectID)
	if err != nil {
		return err
	}
	return s.store.UpdatePipelineRunStatusScoped(ctx, scope, id, from, to, fields)
}

func (s *StepCallback) cancelNonTerminalStepRuns(ctx context.Context, projectID, pipelineRunID string, finishedAt time.Time, reason string) (storepkg.CanceledSteps, error) {
	scope, err := projectScopeOf(projectID)
	if err != nil {
		return storepkg.CanceledSteps{}, err
	}
	return s.store.CancelNonTerminalStepRunsScoped(ctx, scope, pipelineRunID, finishedAt, reason)
}
