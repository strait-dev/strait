package worker

import (
	"cmp"
	"context"
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

func defaultExecutionPolicy(job *domain.Job) executionPolicy {
	rules := job.RetryRules()
	// A custom list states its own delays, so only an explicit max_delay_secs caps it.
	if rules.MaxDelaySecs == 0 && rules.Backoff != domain.RetryBackoffCustom {
		rules.MaxDelaySecs = int(time.Hour / time.Second)
	}
	return executionPolicy{
		maxAttempts:      job.MaxAttempts,
		timeoutSecs:      job.TimeoutSecs,
		retryBackoff:     rules.Backoff,
		retryInitialSecs: cmp.Or(rules.InitialDelaySecs, 1),
		retryMaxSecs:     rules.MaxDelaySecs,
		retryDelaysSecs:  rules.DelaysSecs,
		retryJitterPct:   rules.JitterPct,
		retryOn:          rules.RetryOn,
	}
}

// attemptTimeout is how long one call may take, in either execution mode.
func (p executionPolicy) attemptTimeout() time.Duration {
	if p.timeoutSecs <= 0 {
		// A job saved without a timeout must not start with an expired context.
		return defaultExecutorHTTPTimeout
	}
	return time.Duration(p.timeoutSecs) * time.Second
}

// forRun applies the attempt budget and the attempt timeout the run carries. A workflow run's
// timeout is its step's, which adaptive timeouts may stretch as they do a job's; one a trigger
// asked for is kept as asked.
func (p executionPolicy) forRun(run *domain.JobRun) executionPolicy {
	p.maxAttempts = run.AttemptBudget(p.maxAttempts)
	if run.TimeoutSecsOverride > 0 {
		p.timeoutSecs = run.TimeoutSecsOverride
		p.timeoutFromTrigger = run.WorkflowStepRunID == ""
	}
	return p
}

func (e *Executor) resolveExecutionPolicy(ctx context.Context, run *domain.JobRun, fallback executionPolicy) (executionPolicy, error) {
	if run.WorkflowStepRunID == "" {
		return fallback, nil
	}

	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return fallback, err
	}
	stepRun, err := e.store.GetWorkflowStepRunScoped(ctx, scope, run.WorkflowStepRunID)
	if err != nil {
		return fallback, err
	}
	if stepRun == nil {
		return fallback, fmt.Errorf("%w: %s", store.ErrWorkflowStepRunNotFound, run.WorkflowStepRunID)
	}

	runVersion, err := e.getWorkflowRunVersion(ctx, scope, stepRun.WorkflowRunID)
	if err != nil {
		return fallback, err
	}
	if runVersion.WorkflowID == "" {
		return fallback, nil
	}

	steps, err := e.getWorkflowStepsForVersion(ctx, scope, runVersion.WorkflowID, runVersion.Version)
	if err != nil {
		return fallback, err
	}

	for i := range steps {
		if steps[i].StepRef == stepRun.StepRef {
			return withStepSettings(fallback, &steps[i]), nil
		}
	}

	return fallback, nil
}

// withStepSettings overlays what the workflow step sets on the job's policy.
func withStepSettings(policy executionPolicy, step *domain.WorkflowStep) executionPolicy {
	if step.RetryMaxAttempts > 0 {
		policy.maxAttempts = step.RetryMaxAttempts
	}
	// A step that sets any delay setting replaces the job's delay shape.
	if step.RetryBackoff != "" || step.RetryInitialDelaySecs > 0 || step.RetryMaxDelaySecs > 0 {
		policy.retryBackoff = cmp.Or(step.RetryBackoff, domain.RetryBackoffExponential)
		policy.retryDelaysSecs = nil
	}
	if step.RetryInitialDelaySecs > 0 {
		policy.retryInitialSecs = step.RetryInitialDelaySecs
	}
	if step.RetryMaxDelaySecs > 0 {
		policy.retryMaxSecs = step.RetryMaxDelaySecs
	}
	if step.TimeoutSecsOverride > 0 {
		policy.timeoutSecs = step.TimeoutSecsOverride
	}
	return policy
}

func (e *Executor) getWorkflowRunVersion(ctx context.Context, scope store.ProjectScope, workflowRunID string) (workflowRunVersion, error) {
	loader := func(loadCtx context.Context, key string) (workflowRunVersion, error) {
		wfRun, err := e.store.GetWorkflowRunScoped(loadCtx, scope, key)
		if err != nil {
			return workflowRunVersion{}, err
		}
		if wfRun == nil {
			return workflowRunVersion{}, nil
		}
		return workflowRunVersion{WorkflowID: wfRun.WorkflowID, Version: wfRun.WorkflowVersion}, nil
	}
	if e.runVersionCache == nil {
		return loader(ctx, workflowRunID)
	}
	return e.runVersionCache.Load(ctx, workflowRunID, loader)
}

func (e *Executor) getWorkflowStepsForVersion(ctx context.Context, scope store.ProjectScope, workflowID string, version int) ([]domain.WorkflowStep, error) {
	key := workflowStepsVersionKey{WorkflowID: workflowID, Version: version}
	loader := func(loadCtx context.Context, loadKey workflowStepsVersionKey) ([]domain.WorkflowStep, error) {
		steps, err := e.store.ListStepsByWorkflowVersionScoped(loadCtx, scope, loadKey.WorkflowID, loadKey.Version)
		if err != nil {
			return nil, err
		}
		return domain.CloneWorkflowSteps(steps), nil
	}
	if e.stepsVersionCache == nil {
		return loader(ctx, key)
	}
	return e.stepsVersionCache.Load(ctx, key, loader)
}
