package rest

import (
	"context"
	"net/http"

	"strait/internal/domain"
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
		id := uncheckedPathID(r, pathParamPipelineID)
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
