package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
)

// PipelineLookup resolves a pipeline by slug within a project.
type PipelineLookup interface {
	GetPipelineBySlug(ctx context.Context, projectID, slug string) (*domain.Pipeline, error)
}

// PipelineTriggerer triggers a pipeline run.
type PipelineTriggerer interface {
	TriggerPipeline(
		ctx context.Context,
		pipelineID, projectID string,
		payload json.RawMessage,
		triggeredBy string,
		stepOverrides []domain.StepOverride,
		extraTags map[string]string,
	) (*domain.PipelineRun, error)
}

// JobLookup resolves a job by slug within a project.
type JobLookup interface {
	GetJobBySlug(ctx context.Context, scope store.TenantScope, slug string) (*domain.Job, error)
}

// JobEnqueuer enqueues a new job run.
type JobEnqueuer interface {
	Enqueue(ctx context.Context, run *domain.JobRun) error
}

// errChainStopped marks a chain that goes no further, for a reason that a later try would not change:
// the project's depth limit.
var errChainStopped = errors.New("chain stopped")

// stoppedChain turns the reason a chain stopped for good into a finished chain, and leaves any other
// error to be tried again.
func stoppedChain(err error) error {
	if errors.Is(err, errChainStopped) {
		return nil
	}
	return err
}

// refusedForGood reports whether a start was refused in a way a later try would not change.
func refusedForGood(err error) bool {
	return errors.Is(err, ErrChainRefused) ||
		errors.Is(err, store.ErrJobNotFound) ||
		errors.Is(err, store.ErrPipelineNotFound) ||
		valueLost(err)
}

func (t *OnCompleteTrigger) triggerPipeline(ctx context.Context, run *domain.JobRun, job *domain.Job, payload chainPayload, slug, triggeredBy string, depth int) error {
	if t.pipelineLookup == nil || t.pipelineTrigger == nil {
		return nil
	}

	pipeline, err := t.pipelineLookup.GetPipelineBySlug(ctx, job.ProjectID, slug)
	if err != nil {
		t.logger.Warn("chained pipeline not found",
			"job_id", job.ID,
			"run_id", run.ID,
			"pipeline_slug", slug,
			"trigger_type", triggeredBy,
			"error", err,
		)
		if refusedForGood(err) {
			return nil
		}
		return fmt.Errorf("look up chained pipeline: %w", err)
	}

	input, err := t.inline(ctx, run, payload)
	if err != nil {
		return t.lostPayload(run, job, err)
	}
	wfRun, triggerErr := t.pipelineTrigger.TriggerPipeline(
		ctx,
		pipeline.ID,
		job.ProjectID,
		input,
		triggeredBy,
		nil,
		map[string]string{
			domain.ChainTagSourceJob: job.ID,
			domain.ChainTagSourceRun: run.ID,
			domain.ChainTagDepth:     strconv.Itoa(depth),
		},
	)
	if triggerErr != nil {
		t.logger.Warn("chained pipeline trigger failed",
			"job_id", job.ID,
			"run_id", run.ID,
			"pipeline_id", pipeline.ID,
			"trigger_type", triggeredBy,
			"error", triggerErr,
		)
		if refusedForGood(triggerErr) {
			return nil
		}
		return fmt.Errorf("start chained pipeline: %w", triggerErr)
	}

	t.logger.Info("chained pipeline triggered",
		"job_id", job.ID,
		"run_id", run.ID,
		"pipeline_id", pipeline.ID,
		"pipeline_run_id", wfRun.ID,
		"trigger_type", triggeredBy,
	)
	return nil
}

func (t *OnCompleteTrigger) triggerJob(ctx context.Context, run *domain.JobRun, job *domain.Job, payload chainPayload, slug, triggeredBy string, depth int) error {
	if t.jobLookup == nil || t.jobEnqueuer == nil {
		return nil
	}

	project, err := store.NewProjectScope(job.ProjectID)
	if err != nil {
		t.logger.Warn("chained job not looked up", "job_id", job.ID, "run_id", run.ID, "error", err)
		return nil
	}
	targetJob, err := t.jobLookup.GetJobBySlug(ctx, project, slug)
	if err != nil {
		t.logger.Warn("chained job not found",
			"job_id", job.ID,
			"run_id", run.ID,
			"target_slug", slug,
			"trigger_type", triggeredBy,
			"error", err,
		)
		if refusedForGood(err) {
			return nil
		}
		return fmt.Errorf("look up chained job: %w", err)
	}

	runnable, err := t.projectRunnable(ctx, job.ProjectID)
	if err != nil {
		return err
	}
	if targetJob.EnvironmentArchived() || !runnable {
		t.logger.Info("chained job skipped: project or environment does not accept runs",
			"job_id", job.ID,
			"run_id", run.ID,
			"target_job_id", targetJob.ID,
			"trigger_type", triggeredBy,
		)
		return nil
	}

	downstreamRun := newChainedRun(run, job, targetJob.ID, triggeredBy, depth)
	if err := t.give(ctx, downstreamRun, payload); err != nil {
		if payloadRefused(err) {
			t.logger.Error("chained job not started: its payload cannot be stored",
				"job_id", job.ID, "run_id", run.ID, "target_job_id", targetJob.ID, "error", err)
			return nil
		}
		return err
	}

	return t.enqueueChainedRun(ctx, downstreamRun, targetJob.ID, triggeredBy)
}

// enqueueChainedRun starts a chained run. A refusal that will not change is dropped.
func (t *OnCompleteTrigger) enqueueChainedRun(ctx context.Context, chained *domain.JobRun, targetJobID, triggeredBy string) error {
	sourceJobID, sourceRunID := chained.Tags[domain.ChainTagSourceJob], chained.ParentRunID
	if err := queue.EnqueueWithRetry(ctx, t.jobEnqueuer, chained, queue.DefaultInternalEnqueueRetryConfig()); err != nil {
		t.logger.Warn("chained job enqueue failed",
			"job_id", sourceJobID,
			"run_id", sourceRunID,
			"target_job_id", targetJobID,
			"trigger_type", triggeredBy,
			"error", err,
		)
		if refusedForGood(err) {
			return nil
		}
		return fmt.Errorf("start chained job: %w", err)
	}

	t.logger.Info("chained job triggered",
		"job_id", sourceJobID,
		"run_id", sourceRunID,
		"target_job_id", targetJobID,
		"target_run_id", chained.ID,
		"trigger_type", triggeredBy,
		"lineage_depth", chained.LineageDepth,
	)
	return nil
}

// newChainedRun is the run of the target job that run of job chains to.
func newChainedRun(
	run *domain.JobRun, job *domain.Job, targetJobID, triggeredBy string, depth int,
) *domain.JobRun {
	return &domain.JobRun{
		JobID:        targetJobID,
		ProjectID:    job.ProjectID,
		TriggeredBy:  triggeredBy,
		ParentRunID:  run.ID,
		LineageDepth: depth,
		Tags: map[string]string{
			domain.ChainTagSourceJob: job.ID,
			domain.ChainTagSourceRun: run.ID,
		},
	}
}

// nextChainDepth is the depth of what run chains to. It returns errChainStopped when the project's
// limit is reached, and another error when the limit or the depth cannot be read: nothing is chained
// then, and a later try may succeed.
func (t *OnCompleteTrigger) nextChainDepth(ctx context.Context, run *domain.JobRun, job *domain.Job) (int, error) {
	maxDepth, err := t.maxLineageDepth(ctx, job.ProjectID)
	if err != nil {
		return 0, err
	}
	depth, err := t.chainDepth(ctx, run)
	if err != nil {
		t.logger.Warn("chaining skipped: lineage depth check failed", "job_id", job.ID, "run_id", run.ID, "error", err)
		return 0, err
	}
	if depth >= maxDepth {
		t.logger.Warn("job chain depth limit reached, skipping downstream trigger",
			"job_id", job.ID,
			"run_id", run.ID,
			"lineage_depth", depth,
			"max_depth", maxDepth,
		)
		return 0, errChainStopped
	}
	return depth + 1, nil
}

// pipelineLineageLookup is the part of the job lookup that finds the pipeline
// runs a step's run belongs to.
type pipelineLineageLookup interface {
	GetPipelineStepRunScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.PipelineStepRun, error)
	GetPipelineRunScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.PipelineRun, error)
}

// chainNestingLimit bounds the walk up the parents of a sub-pipeline run.
const chainNestingLimit = 32

// chainDepth is how deep in a chain run is. A step of a pipeline takes the depth
// of its pipeline run and of the pipeline runs above it, because a step's run
// does not record one itself.
func (t *OnCompleteTrigger) chainDepth(ctx context.Context, run *domain.JobRun) (int, error) {
	depth := run.LineageDepth
	lookup, ok := t.jobLookup.(pipelineLineageLookup)
	if !ok || run.PipelineStepRunID == "" {
		return depth, nil
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return 0, fmt.Errorf("chain depth: %w", err)
	}
	step, err := lookup.GetPipelineStepRunScoped(ctx, scope, run.PipelineStepRunID)
	if err != nil {
		return 0, fmt.Errorf("chain depth: %w", err)
	}
	id := step.PipelineRunID
	for level := 0; id != "" && level < chainNestingLimit; level++ {
		wfRun, err := lookup.GetPipelineRunScoped(ctx, scope, id)
		if err != nil {
			return 0, fmt.Errorf("chain depth: %w", err)
		}
		// An absent or unreadable tag counts as the start of a chain.
		if tagged, err := strconv.Atoi(wfRun.Tags[domain.ChainTagDepth]); err == nil {
			depth = max(depth, tagged)
		}
		id = wfRun.ParentPipelineRunID
	}
	return depth, nil
}

// projectSettingsLookup is the part of the job lookup that knows the settings of
// a project.
type projectSettingsLookup interface {
	GetProjectSettings(ctx context.Context, scope store.ProjectScope) (domain.ProjectSettings, error)
}

// maxLineageDepth is how deep a chain of the project may go. It returns an error when the setting
// cannot be read, and nothing is chained then.
func (t *OnCompleteTrigger) maxLineageDepth(ctx context.Context, projectID string) (int, error) {
	lookup, known := t.jobLookup.(projectSettingsLookup)
	if !known {
		return domain.DefaultMaxLineageDepth, nil
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return 0, fmt.Errorf("%w: project scope: %w", errChainStopped, err)
	}
	settings, err := lookup.GetProjectSettings(ctx, scope)
	if err != nil {
		t.logger.Warn("chained job: project settings check failed", "project_id", projectID, "error", err)
		return 0, fmt.Errorf("read project settings: %w", err)
	}
	return settings.MaxLineageDepth, nil
}

// projectRunnableLookup is the part of the job lookup that knows whether a
// project accepts new runs.
type projectRunnableLookup interface {
	IsProjectRunnable(ctx context.Context, scope store.ProjectScope) (bool, error)
}

// projectRunnable reports whether the project accepts new runs. It returns an error when that
// cannot be read, and nothing is chained then.
func (t *OnCompleteTrigger) projectRunnable(ctx context.Context, projectID string) (bool, error) {
	lookup, ok := t.jobLookup.(projectRunnableLookup)
	if !ok {
		return true, nil
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		//nolint:nilerr // a project id that cannot name a scope never will, so the chain is refused for good
		return false, nil
	}
	runnable, err := lookup.IsProjectRunnable(ctx, scope)
	if err != nil {
		t.logger.Warn("chained job: project state check failed", "project_id", projectID, "error", err)
		return false, fmt.Errorf("check project state: %w", err)
	}
	return runnable, nil
}
