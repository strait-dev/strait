package api

import (
	"context"
	"errors"
	"net/http"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"
)

// requireWorkflowReach answers an environment-bound key 404 on every route under
// a workflow outside its environment, so that no handler can forget the check. A
// project-wide key passes without a read.
func (s *Server) requireWorkflowReach(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if environmentIDFromContext(ctx) == "" {
			next.ServeHTTP(w, r)
			return
		}
		id := chi.URLParam(r, "workflowID")
		var err error
		if r.Method == http.MethodGet {
			err = s.startTargets().CheckWorkflowRead(ctx, accessActor(ctx), id)
		} else {
			err = s.startTargets().CheckEnvironment(ctx, accessActor(ctx), "workflow", id)
		}
		if err != nil {
			writeAnswer(w, r, answerOf(startEnvironmentError(err, "workflow not found")), "workflow environment")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// requireWorkflowRunReach is requireWorkflowReach for the routes under a
// workflow run.
func (s *Server) requireWorkflowRunReach(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if environmentIDFromContext(r.Context()) == "" {
			next.ServeHTTP(w, r)
			return
		}
		err := s.reachWorkflowRun(r, chi.URLParam(r, "workflowRunID"))
		if err != nil {
			writeAnswer(w, r, answerOf(err), "workflow run environment")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// reachWorkflowRun refuses an environment-bound key a workflow run of the
// request's project outside its environment.
func (s *Server) reachWorkflowRun(r *http.Request, runID string) error {
	ctx := r.Context()
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return err
	}
	run, err := s.store.GetWorkflowRunScoped(ctx, scope, runID)
	switch {
	case errors.Is(err, store.ErrWorkflowRunNotFound), err == nil && run == nil:
		return huma.Error404NotFound("workflow run not found")
	case err != nil:
		return internalError("failed to get workflow run", err)
	}
	if r.Method == http.MethodGet {
		err = s.startTargets().CheckWorkflowRunRead(ctx, accessActor(ctx), run)
	} else {
		err = s.startTargets().CheckWorkflowRun(ctx, accessActor(ctx), run)
	}
	if err != nil {
		return startEnvironmentError(err, "workflow run not found")
	}
	return nil
}

// visibleStepRuns lists the step runs of a pipeline run that the caller may see.
// A key bound to an environment reads only the steps that ran in it.
func (s *Server) visibleStepRuns(ctx context.Context, projectID, workflowRunID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowStepRun, error) {
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	return s.store.ListStepRunsByWorkflowRunScoped(ctx, scope, workflowRunID, limit, cursor)
}
