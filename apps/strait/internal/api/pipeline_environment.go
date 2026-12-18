package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"

	"strait/internal/domain"
	"strait/internal/store"
)

// requirePipelineReach answers an environment-bound key 404 on every route under
// a pipeline outside its environment, so that no handler can forget the check. A
// project-wide key passes without a read.
func (s *Server) requirePipelineReach(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if environmentIDFromContext(ctx) == "" {
			next.ServeHTTP(w, r)
			return
		}
		id := chi.URLParam(r, "pipelineID")
		var err error
		if r.Method == http.MethodGet {
			err = s.startTargets().CheckPipelineRead(ctx, accessActor(ctx), id)
		} else {
			err = s.startTargets().CheckEnvironment(ctx, accessActor(ctx), fieldPipeline, id)
		}
		if err != nil {
			writeAnswer(w, r, answerOf(startEnvironmentError(err, "pipeline not found")), "pipeline environment")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// requirePipelineRunReach is requirePipelineReach for the routes under a
// pipeline run.
func (s *Server) requirePipelineRunReach(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if environmentIDFromContext(r.Context()) == "" {
			next.ServeHTTP(w, r)
			return
		}
		err := s.reachPipelineRun(r, chi.URLParam(r, "pipelineRunID"))
		if err != nil {
			writeAnswer(w, r, answerOf(err), "pipeline run environment")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// reachPipelineRun refuses an environment-bound key a pipeline run of the
// request's project outside its environment.
func (s *Server) reachPipelineRun(r *http.Request, runID string) error {
	ctx := r.Context()
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return err
	}
	run, err := s.pipelineRunStore().GetPipelineRunScoped(ctx, scope, runID)
	switch {
	case errors.Is(err, store.ErrPipelineRunNotFound), err == nil && run == nil:
		return huma.Error404NotFound("pipeline run not found")
	case err != nil:
		return internalError("failed to get pipeline run", err)
	}
	if r.Method != http.MethodGet {
		return s.requireRunEnvironment(ctx, run)
	}
	if err := s.startTargets().CheckPipelineRunRead(ctx, accessActor(ctx), run); err != nil {
		return startEnvironmentError(err, "pipeline run not found")
	}
	return nil
}

// visibleStepRuns lists the step runs of a pipeline run that the caller may see, without the values of hidden runs.
// A key bound to an environment reads only the steps that ran in it.
func (s *Server) visibleStepRuns(ctx context.Context, projectID, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error) {
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	stepRuns, err := s.pipelineRunStore().ListStepRunsByPipelineRunScoped(ctx, scope, pipelineRunID, limit, cursor)
	if err != nil {
		return nil, err
	}
	return stepRuns, s.hideStepValues(ctx, projectID, stepRuns)
}
