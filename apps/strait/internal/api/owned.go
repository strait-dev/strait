package api

import (
	"context"

	"strait/internal/domain"
	"strait/internal/store"
)

// A handler acts on an object named by id only after loading it here. A row the
// caller does not own is answered as a missing one, so the two cannot be told
// apart. The scoped statement and row level security leave other projects' rows
// out first; the check on the row read is the layer that depends on neither.
//
// The owned form of a loader answers with the handler's error. The find form
// answers with the store's not found error, for a caller that skips what it does
// not own or answers it in its own words.

// findJob returns the job of the caller's project and environment.
func (s *Server) findJob(ctx context.Context, id string) (*domain.Job, error) {
	return findJobWith(ctx, id, s.tenantJob)
}

// findJobWith is findJob over another read, such as a cached one.
func findJobWith(ctx context.Context, id string, read func(context.Context, string) (*domain.Job, error)) (*domain.Job, error) {
	job, err := read(ctx, id)
	if err != nil {
		return nil, err
	}
	if job == nil || requireProjectMatch(ctx, job.ProjectID) != nil || requireEnvironmentMatch(ctx, job.EnvironmentID) != nil {
		return nil, store.ErrJobNotFound
	}
	return job, nil
}

func (s *Server) ownedJob(ctx context.Context, id string) (*domain.Job, error) {
	job, err := s.findJob(ctx, id)
	if err != nil {
		return nil, lookupError(err, store.ErrJobNotFound, "job not found", "failed to get job")
	}
	return job, nil
}
