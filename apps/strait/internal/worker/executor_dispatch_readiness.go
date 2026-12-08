package worker

import (
	"context"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

type httpDispatchReadiness struct {
	prefetch        dispatchPrefetch
	releaseBulkhead func()
	// setupErr is why the call cannot be built. The run is started before it
	// is ended, like any other setup failure.
	setupErr error
	ok       bool
}

func (e *Executor) prepareHTTPDispatch(
	ctx context.Context,
	run *domain.JobRun,
	job *domain.Job,
	policy executionPolicy,
) httpDispatchReadiness {
	setupErr := e.applyEnvironmentEndpointOverride(ctx, run, job)
	prefetch := e.prefetchDispatchGuards(ctx, job, policy)
	if !e.checkEndpointGuards(ctx, run, job, prefetch) {
		return httpDispatchReadiness{}
	}

	releaseBulkhead, ok := e.acquireHTTPDispatchSlot(ctx, run, job, prefetch)
	if !ok {
		return httpDispatchReadiness{}
	}
	return httpDispatchReadiness{
		prefetch:        prefetch,
		releaseBulkhead: releaseBulkhead,
		setupErr:        setupErr,
		ok:              true,
	}
}

func (e *Executor) acquireHTTPDispatchSlot(
	ctx context.Context,
	run *domain.JobRun,
	job *domain.Job,
	prefetch dispatchPrefetch,
) (func(), bool) {
	bulkheadLimit := httpDispatchConcurrencyLimit(job, prefetch)
	if !e.tryAcquireBulkheadSlot(job.ID, bulkheadLimit) {
		bulkheadRetryAt := NextRetryAt(run.Attempt)
		e.waitRun(ctx, run, "job bulkhead at capacity", &bulkheadRetryAt)
		return nil, false
	}
	return func() {
		e.releaseBulkheadSlot(job.ID, bulkheadLimit)
	}, true
}

func httpDispatchConcurrencyLimit(job *domain.Job, prefetch dispatchPrefetch) int {
	// The probe is the one call an unhealthy endpoint is owed; throttling it to
	// zero slots would waste the claim.
	if prefetch.healthScore == nil || prefetch.healthProbe {
		return job.MaxConcurrency
	}
	return ThrottledConcurrency(prefetch.healthScore, job.MaxConcurrency)
}

func (e *Executor) dispatchTimeout(job *domain.Job, policy executionPolicy, stats *store.JobHealthStats) time.Duration {
	timeout := time.Duration(policy.timeoutSecs) * time.Second
	if timeout <= 0 {
		// A job saved without a timeout must not start with an expired context.
		timeout = defaultExecutorHTTPTimeout
	}
	if stats == nil || stats.P95DurationSecs <= 0 {
		return timeout
	}
	adaptiveTimeout := time.Duration(stats.P95DurationSecs * 1.5 * float64(time.Second))
	if adaptiveTimeout <= timeout {
		return timeout
	}
	e.logger.Debug("using adaptive timeout", "job_id", job.ID, "p95_secs", stats.P95DurationSecs, "timeout", adaptiveTimeout)
	return adaptiveTimeout
}

func (e *Executor) getJobHealthStats(ctx context.Context, projectID, jobID string, now time.Time) (*store.JobHealthStats, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	since := now.Add(-24 * time.Hour)
	if e.jobHealthCache == nil {
		return e.store.GetJobHealthStatsScoped(ctx, scope, jobID, since)
	}
	return e.jobHealthCache.Load(ctx, jobID, func(loadCtx context.Context, id string) (*store.JobHealthStats, error) {
		// Other dispatches of the job wait on this load, and a refresh runs after
		// the one that triggered it is done.
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(loadCtx), jobHealthLoadTimeout)
		defer cancel()
		return e.store.GetJobHealthStatsScoped(loadCtx, scope, id, since)
	})
}
