package rest

import (
	"context"
	"maps"
	"slices"

	"strait/internal/domain"
	"strait/internal/usage"
)

// jobBatch is the prepared items of a batch create. jobs[i] is nil when item i
// was refused before it could be built, and failures[i] says why an item is not
// stored.
type jobBatch struct {
	jobs     []*domain.Job
	failures []*itemFailure
}

// storeBatch inserts the prepared jobs, each on its own savepoint, so one that is
// refused fails alone.
func (s *Server) storeBatch(ctx context.Context, batch jobBatch) error {
	if err := s.lockBatchLimits(ctx, batch); err != nil {
		return err
	}
	for _, i := range batchInsertOrder(batch.jobs, batch.failures) {
		batch.failures[i] = s.runItem(ctx, "batch job create", func(itemCtx context.Context) error {
			return s.insertJob(itemCtx, batch.jobs[i], "failed to create job")
		}, "index", i)
	}
	return nil
}

// shareProjectConfigs takes the configuration lock of every project of a batch before the first limit lock,
// or the batch could hold a limit that the apply of a bundle to one of its later projects waits for.
func (s *Server) shareProjectConfigs(ctx context.Context, sortedProjectIDs []string) error {
	for _, projectID := range sortedProjectIDs {
		if err := s.shareProjectConfig(ctx, projectID); err != nil {
			return err
		}
	}
	return nil
}

// lockBatchLimits takes every limit lock the inserts will ask for, before the
// first: by project, the jobs of the organization, then max_jobs, the order a single
// create takes them in. A lock taken between two inserts is waited for while the
// batch holds a slug that the lock's holder may want.
func (s *Server) lockBatchLimits(ctx context.Context, batch jobBatch) error {
	creates := map[string]struct{}{}
	for i, job := range batch.jobs {
		if batch.failures[i] == nil {
			creates[job.ProjectID] = struct{}{}
		}
	}
	projects := slices.Sorted(maps.Keys(creates))
	if err := s.shareProjectConfigs(ctx, projects); err != nil {
		return err
	}
	for _, projectID := range projects {
		if err := s.lockCreate(ctx, projectID, usage.LimitJobs); err != nil {
			return err
		}
		if err := s.lockJobCreate(ctx, projectID); err != nil {
			return err
		}
	}
	return nil
}
