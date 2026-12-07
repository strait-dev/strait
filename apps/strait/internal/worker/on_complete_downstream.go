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

// WorkflowLookup resolves a workflow by slug within a project.
type WorkflowLookup interface {
	GetWorkflowBySlug(ctx context.Context, projectID, slug string) (*domain.Workflow, error)
}

// WorkflowTriggerer triggers a workflow run.
type WorkflowTriggerer interface {
	TriggerWorkflow(
		ctx context.Context,
		workflowID, projectID string,
		payload json.RawMessage,
		triggeredBy string,
		stepOverrides []domain.StepOverride,
		extraTags map[string]string,
	) (*domain.WorkflowRun, error)
}

// JobLookup resolves a job by slug within a project.
type JobLookup interface {
	GetJobBySlug(ctx context.Context, scope store.TenantScope, slug string) (*domain.Job, error)
}

// JobEnqueuer enqueues a new job run.
type JobEnqueuer interface {
	Enqueue(ctx context.Context, run *domain.JobRun) error
}

// chainRefusal reports that a start was refused for a reason a later attempt
// would not lift: the target is gone or off, or a limit is used up.
func chainRefusal(err error) bool {
	return errors.Is(err, domain.ErrChainRefused) ||
		errors.Is(err, domain.ErrWorkflowRunLimit) ||
		errors.Is(err, domain.ErrIdempotencyConflict) ||
		errors.Is(err, queue.ErrEnqueueTerminal) ||
		errors.Is(err, store.ErrWorkflowNotFound) ||
		errors.Is(err, store.ErrJobNotFound) ||
		queue.IsUsageLimit(err)
}

// chainFailure logs a refused target. It returns the error of a start that a
// later attempt may make.
func (t *OnCompleteTrigger) chainFailure(ctx context.Context, msg string, err error, attrs ...any) error {
	if !chainRefusal(err) {
		return fmt.Errorf("%s: %w", msg, err)
	}
	recordChainOutcome(ctx, chainRefused)
	t.logger.Warn(msg, append(attrs, "error", err)...)
	return nil
}

func (t *OnCompleteTrigger) triggerWorkflow(ctx context.Context, run *domain.JobRun, job *domain.Job, payload json.RawMessage, slug, triggeredBy string, depth int) error {
	if t.workflowLookup == nil || t.workflowTrigger == nil {
		return nil
	}
	attrs := []any{"job_id", job.ID, "run_id", run.ID, "workflow_slug", slug, "trigger_type", triggeredBy}

	workflow, err := t.workflowLookup.GetWorkflowBySlug(ctx, job.ProjectID, slug)
	if err != nil {
		return t.chainFailure(ctx, "chained workflow not found", err, attrs...)
	}

	runnable, err := t.projectRunnable(ctx, job.ProjectID)
	if err != nil {
		return fmt.Errorf("chained workflow: %w", err)
	}
	if !runnable {
		recordChainOutcome(ctx, chainRefused)
		t.logger.Info("chained workflow skipped: project does not accept runs", attrs...)
		return nil
	}

	wfRun, err := t.workflowTrigger.TriggerWorkflow(
		ctx,
		workflow.ID,
		job.ProjectID,
		payload,
		triggeredBy,
		nil,
		map[string]string{
			domain.ChainTagSourceJob: job.ID,
			domain.ChainTagSourceRun: run.ID,
			domain.ChainTagDepth:     strconv.Itoa(depth),
		},
	)
	if err != nil {
		return t.chainFailure(ctx, "chained workflow trigger failed", err, attrs...)
	}

	recordChainOutcome(ctx, chainStarted)
	t.logger.Info("chained workflow triggered",
		"job_id", job.ID,
		"run_id", run.ID,
		"workflow_id", workflow.ID,
		"workflow_run_id", wfRun.ID,
		"trigger_type", triggeredBy,
	)
	return nil
}

func (t *OnCompleteTrigger) triggerJob(ctx context.Context, run *domain.JobRun, job *domain.Job, payload json.RawMessage, slug, triggeredBy string, depth int) error {
	if t.jobLookup == nil || t.jobEnqueuer == nil {
		return nil
	}
	attrs := []any{"job_id", job.ID, "run_id", run.ID, "target_slug", slug, "trigger_type", triggeredBy}

	project, err := store.NewProjectScope(job.ProjectID)
	if err != nil {
		recordChainOutcome(ctx, chainRefused)
		t.logger.Warn("chained job not looked up", "job_id", job.ID, "run_id", run.ID, "error", err)
		return nil
	}
	targetJob, err := t.jobLookup.GetJobBySlug(ctx, project, slug)
	if err != nil {
		return t.chainFailure(ctx, "chained job not found", err, attrs...)
	}

	runnable, err := t.projectRunnable(ctx, job.ProjectID)
	if err != nil {
		return fmt.Errorf("chained job: %w", err)
	}
	if targetJob.EnvironmentArchived() || !runnable {
		recordChainOutcome(ctx, chainRefused)
		t.logger.Info("chained job skipped: project or environment does not accept runs", attrs...)
		return nil
	}

	downstreamRun := &domain.JobRun{
		JobID:        targetJob.ID,
		ProjectID:    job.ProjectID,
		Payload:      payload,
		TriggeredBy:  triggeredBy,
		ParentRunID:  run.ID,
		LineageDepth: depth,
		Tags: map[string]string{
			domain.ChainTagSourceJob: job.ID,
			domain.ChainTagSourceRun: run.ID,
		},
	}

	if err := queue.EnqueueWithRetry(ctx, t.jobEnqueuer, downstreamRun, queue.DefaultInternalEnqueueRetryConfig()); err != nil {
		return t.chainFailure(ctx, "chained job enqueue failed", err, attrs...)
	}

	recordChainOutcome(ctx, chainStarted)
	t.logger.Info("chained job triggered",
		"job_id", job.ID,
		"run_id", run.ID,
		"target_job_id", targetJob.ID,
		"target_run_id", downstreamRun.ID,
		"trigger_type", triggeredBy,
		"lineage_depth", downstreamRun.LineageDepth,
	)
	return nil
}

// nextChainDepth is the depth of what run chains to. ok is false when nothing is
// to be chained: the project's limit is reached, or it could not be checked,
// which is the error.
func (t *OnCompleteTrigger) nextChainDepth(ctx context.Context, run *domain.JobRun, job *domain.Job) (next int, ok bool, err error) {
	maxDepth, err := t.maxLineageDepth(ctx, job.ProjectID)
	if err != nil {
		return 0, false, err
	}
	depth, err := t.chainDepth(ctx, run)
	if err != nil {
		return 0, false, err
	}
	if depth >= maxDepth {
		recordChainOutcome(ctx, chainRefused)
		t.logger.Warn("job chain depth limit reached, skipping downstream trigger",
			"job_id", job.ID,
			"run_id", run.ID,
			"lineage_depth", depth,
			"max_depth", maxDepth,
		)
		return 0, false, nil
	}
	return depth + 1, true, nil
}

// workflowLineageLookup is the part of the job lookup that finds the workflow
// runs a step's run belongs to.
type workflowLineageLookup interface {
	GetWorkflowStepRun(ctx context.Context, id string) (*domain.WorkflowStepRun, error)
	GetWorkflowRun(ctx context.Context, id string) (*domain.WorkflowRun, error)
}

// chainNestingLimit bounds the walk up the parents of a sub-workflow run.
const chainNestingLimit = 32

// chainDepth is how deep in a chain run is. A step of a workflow takes the depth
// of its workflow run and of the workflow runs above it, because a step's run
// does not record one itself.
func (t *OnCompleteTrigger) chainDepth(ctx context.Context, run *domain.JobRun) (int, error) {
	depth := run.LineageDepth
	lookup, ok := t.jobLookup.(workflowLineageLookup)
	if !ok || run.WorkflowStepRunID == "" {
		return depth, nil
	}
	step, err := lookup.GetWorkflowStepRun(ctx, run.WorkflowStepRunID)
	if err != nil {
		return 0, fmt.Errorf("chain depth: %w", err)
	}
	id := step.WorkflowRunID
	for level := 0; id != "" && level < chainNestingLimit; level++ {
		wfRun, err := lookup.GetWorkflowRun(ctx, id)
		if err != nil {
			return 0, fmt.Errorf("chain depth: %w", err)
		}
		// An absent or unreadable tag counts as the start of a chain.
		if tagged, err := strconv.Atoi(wfRun.Tags[domain.ChainTagDepth]); err == nil {
			depth = max(depth, tagged)
		}
		id = wfRun.ParentWorkflowRunID
	}
	return depth, nil
}

// projectSettingsLookup is the part of the job lookup that knows the settings of
// a project.
type projectSettingsLookup interface {
	GetProjectSettings(ctx context.Context, scope store.ProjectScope) (domain.ProjectSettings, error)
}

// maxLineageDepth is how deep a chain of the project may go.
func (t *OnCompleteTrigger) maxLineageDepth(ctx context.Context, projectID string) (int, error) {
	lookup, known := t.jobLookup.(projectSettingsLookup)
	if !known {
		return domain.DefaultMaxLineageDepth, nil
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return 0, fmt.Errorf("lineage depth limit: %w", err)
	}
	settings, err := lookup.GetProjectSettings(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("lineage depth limit: %w", err)
	}
	return settings.MaxLineageDepth, nil
}

// projectRunnableLookup is the part of the job lookup that knows whether a
// project accepts new runs.
type projectRunnableLookup interface {
	IsProjectRunnable(ctx context.Context, scope store.ProjectScope) (bool, error)
}

func (t *OnCompleteTrigger) projectRunnable(ctx context.Context, projectID string) (bool, error) {
	lookup, ok := t.jobLookup.(projectRunnableLookup)
	if !ok {
		return true, nil
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return false, fmt.Errorf("check project state: %w", err)
	}
	runnable, err := lookup.IsProjectRunnable(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("check project state: %w", err)
	}
	return runnable, nil
}
