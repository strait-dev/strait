package worker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

const workflowStepVisibilityRetryDelay time.Duration = 250 * time.Millisecond

// resolveJobForRun loads the job as the version the run is pinned to had it.
func (e *Executor) resolveJobForRun(ctx context.Context, run *domain.JobRun) (*domain.Job, error) {
	current, err := e.currentRunJob(ctx, run)
	if err != nil {
		return nil, err
	}
	if current.Version == run.JobVersion {
		return cloneJob(current), nil
	}

	loadVersion := func(loadCtx context.Context, key jobVersionKey) (*domain.Job, error) {
		scope, serr := store.NewProjectScope(run.ProjectID)
		if serr != nil {
			return nil, serr
		}
		job, err := e.store.GetJobAtVersionScoped(loadCtx, scope, key.JobID, key.Version)
		if err != nil {
			return nil, err
		}
		if job == nil {
			return nil, store.ErrJobNotFound
		}
		return cloneJob(job), nil
	}
	if e.jobVersionCache != nil {
		return e.jobVersionCache.Load(ctx, jobVersionKey{JobID: run.JobID, Version: run.JobVersion}, loadVersion)
	}
	return loadVersion(ctx, jobVersionKey{JobID: run.JobID, Version: run.JobVersion})
}

// currentRunJob is the job of the run as it is now, from the cache when it holds it.
func (e *Executor) currentRunJob(ctx context.Context, run *domain.JobRun) (*domain.Job, error) {
	if e.jobCache != nil {
		if cached, err := e.jobCache.Get(ctx, run.JobID); err == nil {
			if current := cloneJob(cached); current != nil {
				return current, nil
			}
		}
	}

	loadCurrent := func(loadCtx context.Context, jobID string) (*domain.Job, error) {
		return e.loadScopedJob(loadCtx, run.ProjectID, jobID)
	}
	var current *domain.Job
	var err error
	if e.jobCache != nil {
		current, err = e.jobCache.Load(ctx, run.JobID, loadCurrent)
	} else {
		current, err = loadCurrent(ctx, run.JobID)
	}
	if err != nil {
		return nil, fmt.Errorf("load current job: %w", err)
	}
	current = cloneJob(current)
	if current == nil {
		return nil, store.ErrJobNotFound
	}
	return current, nil
}

func (e *Executor) loadScopedJob(ctx context.Context, projectID, jobID string) (*domain.Job, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	job, err := e.store.GetJobScoped(ctx, scope, jobID)
	if err != nil {
		return nil, err
	}
	if job == nil {
		return nil, store.ErrJobNotFound
	}
	return cloneJob(job), nil
}

func (e *Executor) resolveDispatchJobAndPolicy(ctx context.Context, run *domain.JobRun) (*domain.Job, executionPolicy, bool) {
	job, err := e.resolveJobForRun(ctx, run)
	if err != nil {
		e.logger.Error(
			"job lookup failed",
			"run_id", run.ID,
			"job_id", run.JobID,
			"job_version", run.JobVersion,
			"error", err,
		)
		e.handleSystemFailure(ctx, run, "job not found")
		return nil, executionPolicy{}, false
	}
	if job == nil {
		e.logger.Error(
			"job lookup returned nil",
			"run_id", run.ID,
			"job_id", run.JobID,
			"job_version", run.JobVersion,
		)
		e.handleSystemFailure(ctx, run, "job not found")
		return nil, executionPolicy{}, false
	}

	policy, err := e.resolveExecutionPolicy(ctx, run, defaultExecutionPolicy(job).forRun(run))
	if err != nil {
		if errors.Is(err, store.ErrWorkflowStepRunNotFound) {
			retryAt := time.Now().Add(workflowStepVisibilityRetryDelay)
			e.logger.Warn("workflow step run not visible yet; requeueing run",
				"run_id", run.ID,
				"workflow_step_run_id", run.WorkflowStepRunID,
				"retry_at", retryAt,
			)
			e.snoozeRun(ctx, run, "workflow step run not visible yet", &retryAt)
			return nil, executionPolicy{}, false
		}
		e.logger.Error("failed to resolve execution policy", "run_id", run.ID, "error", err)
		e.handleSystemFailureWithJob(ctx, run, job, "resolve execution policy")
		return nil, executionPolicy{}, false
	}
	// Both dispatch paths mint the run token from the run.
	if policy.timeoutSecs != job.TimeoutSecs {
		run.TimeoutSecsOverride = policy.timeoutSecs
	}
	return job, policy, true
}
