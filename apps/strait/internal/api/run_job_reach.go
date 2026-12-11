package api

import (
	"context"
	"errors"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
)

// An action that runs an old run again uses the configuration its job has now,
// so it needs the environment of the run and the environment of the job. A caller
// that does not see the run is answered as if it did not exist; one that sees it
// but not the job is refused with 403.

var errRunJobOutOfReach = huma.Error403Forbidden("the run's job is in another environment; use a project-wide key")

// requireRunJobReach refuses an environment-bound key an action on a run it sees
// whose job is now outside its environment. A job that is gone has no
// environment to protect, and the action answers for itself.
func (s *Server) requireRunJobReach(ctx context.Context, jobID string) error {
	if environmentIDFromContext(ctx) == "" {
		return nil
	}
	job, err := s.projectJob(ctx, jobID)
	switch {
	case errors.Is(err, store.ErrJobNotFound), err == nil && job == nil:
		return nil
	case err != nil:
		return internalError("failed to get job", err)
	case requireEnvironmentMatch(ctx, job.EnvironmentID) != nil:
		return errRunJobOutOfReach
	}
	return nil
}

// requireWaitJobReach is requireRunJobReach for an event wait of a job run:
// sending its event puts the run back in the queue.
func (s *Server) requireWaitJobReach(ctx context.Context, trigger *domain.EventTrigger) error {
	if environmentIDFromContext(ctx) == "" || trigger.SourceType != domain.EventSourceJobRun || trigger.JobRunID == "" {
		return nil
	}
	run, err := s.tenantRun(ctx, trigger.JobRunID)
	switch {
	case errors.Is(err, store.ErrRunNotFound), err == nil && run == nil:
		return huma.Error404NotFound("event trigger not found")
	case err != nil:
		return internalError("failed to get run", err)
	}
	return s.requireRunJobReach(ctx, run.JobID)
}
