package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

// batchSlug names a job as a chain does: by its slug in its project.
type batchSlug struct{ projectID, slug string }

// slugsOfBatch is what the jobs of a batch can chain to among themselves, for a
// key bound to an environment. Every job such a batch creates is in that
// environment, so a chain to one of these slugs is satisfied by the batch
// creating it, and by nothing else: a job already under the slug may be in
// another environment. A key bound to none chains to any job, and gets nothing
// here.
func slugsOfBatch(ctx context.Context, items []CreateJobRequest) map[batchSlug]bool {
	if environmentIDFromContext(ctx) == "" {
		return nil
	}
	slugs := make(map[batchSlug]bool, len(items))
	for i := range items {
		slugs[batchSlug{projectID: items[i].ProjectID, slug: items[i].Slug}] = true
	}
	return slugs
}

// chainsInBatch lists the slugs job chains to that other items of its batch name.
func chainsInBatch(job *domain.Job, inBatch map[batchSlug]bool) []string {
	var targets []string
	for _, slug := range []string{job.OnCompleteTriggerJob, job.OnFailureTriggerJob} {
		if slug != "" && slug != job.Slug && inBatch[batchSlug{projectID: job.ProjectID, slug: slug}] {
			targets = append(targets, slug)
		}
	}
	return targets
}

// withoutChainsInBatch is job as its chains are checked against what is stored:
// the chains to other items of its batch are checked when the batch stores them.
func withoutChainsInBatch(job *domain.Job, inBatch map[batchSlug]bool) *domain.Job {
	targets := chainsInBatch(job, inBatch)
	if len(targets) == 0 {
		return job
	}
	checked := *job
	if slices.Contains(targets, checked.OnCompleteTriggerJob) {
		checked.OnCompleteTriggerJob = ""
	}
	if slices.Contains(targets, checked.OnFailureTriggerJob) {
		checked.OnFailureTriggerJob = ""
	}
	return &checked
}

// errBatchRunsAgain rolls back a pass that stored a job without the job of the
// batch it chains to.
var errBatchRunsAgain = errors.New("a chaining target of the batch was not created")

// jobBatch is the prepared items of a batch create. jobs[i] is nil when item i
// was refused before it could be built, and failures[i] says why an item is not
// stored.
type jobBatch struct {
	items    []CreateJobRequest
	inBatch  map[batchSlug]bool
	jobs     []*domain.Job
	failures []*itemFailure
}

// storeBatch inserts the prepared jobs. The inserts of a batch whose jobs chain
// to each other share a savepoint: a pass that leaves a source without its target
// is rolled back and run again without that source. Each pass that runs again has
// failed at least one more item, so it ends (specs/batch-create).
func (s *Server) storeBatch(ctx context.Context, batch jobBatch) error {
	if err := s.lockBatchLimits(ctx, batch); err != nil {
		return err
	}
	chained := slices.ContainsFunc(batch.jobs, func(job *domain.Job) bool {
		return job != nil && len(chainsInBatch(job, batch.inBatch)) > 0
	})
	if !chained {
		s.insertBatch(ctx, batch)
		return nil
	}
	for {
		s.failBrokenChains(ctx, batch)
		err := s.inSavepoint(ctx, nil, func(passCtx context.Context, _ store.DBTX) error {
			s.insertBatch(passCtx, batch)
			if _, _, broken := batch.brokenChain(); broken {
				return errBatchRunsAgain
			}
			return nil
		})
		if errors.Is(err, errBatchRunsAgain) {
			continue
		}
		if err != nil {
			return internalError("failed to create jobs", err)
		}
		return nil
	}
}

func (s *Server) insertBatch(ctx context.Context, batch jobBatch) {
	for _, i := range batchInsertOrder(batch.jobs, batch.failures) {
		batch.failures[i] = s.runItem(ctx, "batch job create", func(itemCtx context.Context) error {
			return s.insertJob(itemCtx, batch.jobs[i], "failed to create job")
		}, "index", i)
	}
}

// brokenChain returns an item that is still to be stored, or was, and chains to a
// slug of the batch that no such item has.
func (b jobBatch) brokenChain() (item int, target string, broken bool) {
	live := make(map[batchSlug]bool, len(b.jobs))
	for i, job := range b.jobs {
		if b.failures[i] == nil {
			live[batchSlug{projectID: job.ProjectID, slug: job.Slug}] = true
		}
	}
	for i, job := range b.jobs {
		if b.failures[i] != nil {
			continue
		}
		for _, slug := range chainsInBatch(job, b.inBatch) {
			if !live[batchSlug{projectID: job.ProjectID, slug: slug}] {
				return i, slug, true
			}
		}
	}
	return 0, "", false
}

// failBrokenChains fails every item that chains to a job the batch does not
// create, and then those that chain to these.
func (s *Server) failBrokenChains(ctx context.Context, batch jobBatch) {
	for {
		i, target, broken := batch.brokenChain()
		if !broken {
			return
		}
		cause := batch.chainTargetError(batchSlug{projectID: batch.jobs[i].ProjectID, slug: target})
		batch.failures[i] = s.runItem(ctx, "batch job create", func(context.Context) error { return cause }, "index", i)
	}
}

// chainTargetError is what a source is told. When the server failed its target,
// sending the batch again may create both.
func (b jobBatch) chainTargetError(target batchSlug) error {
	for i := range b.items {
		item := &b.items[i]
		failure := b.failures[i]
		if (batchSlug{projectID: item.ProjectID, slug: item.Slug}) == target && failure != nil && failure.status >= http.StatusInternalServerError {
			return &typedAPIError{status: http.StatusServiceUnavailable, apiError: APIError{
				Message: fmt.Sprintf("chaining target job %q of this batch was not created; retry the batch", target.slug),
			}}
		}
	}
	return huma.Error404NotFound(fmt.Sprintf("chaining target not found: job %q of this batch was not created", target.slug))
}

// lockBatchLimits takes every limit lock the inserts will ask for, before the
// first: by project, jobs then cron schedules then max_jobs, the order a single
// create takes them in. A lock taken between two inserts is waited for while the
// batch holds a slug that the lock's holder may want.
func (s *Server) lockBatchLimits(ctx context.Context, batch jobBatch) error {
	cronOf := map[string]bool{}
	for i, job := range batch.jobs {
		if batch.failures[i] == nil {
			cronOf[job.ProjectID] = cronOf[job.ProjectID] || job.Cron != ""
		}
	}
	projects := make([]string, 0, len(cronOf))
	for projectID := range cronOf {
		projects = append(projects, projectID)
	}
	slices.Sort(projects)
	for _, projectID := range projects {
		if err := s.lockCreate(ctx, projectID, usage.LimitJobs); err != nil {
			return err
		}
		if cronOf[projectID] {
			if err := s.lockCreate(ctx, projectID, usage.LimitCronSchedules); err != nil {
				return err
			}
		}
		if err := s.lockJobCreate(ctx, projectID); err != nil {
			return err
		}
	}
	return nil
}
