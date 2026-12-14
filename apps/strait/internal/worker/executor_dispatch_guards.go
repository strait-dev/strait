package worker

import (
	"context"
	"time"

	"github.com/leonardomso/tick"

	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

// dispatchPrefetch groups the endpoint guards that must be evaluated after
// environment endpoint overrides, because every check keys off the final URL.
type dispatchPrefetch struct {
	circuitAllowed bool
	circuitRetryAt *time.Time
	circuitErr     error
	healthScore    *domain.EndpointHealthScore
	healthAllowed  bool
	healthErr      error
	// healthProbe marks a call admitted to an unhealthy endpoint as its probe.
	// A probe answer is never cached: the next call must ask again.
	healthProbe   bool
	adaptiveStats *store.JobHealthStats
}

func (e *Executor) prefetchDispatchGuards(
	ctx context.Context,
	job *domain.Job,
	policy executionPolicy,
) dispatchPrefetch {
	endpointKey := dispatch.EndpointKey(job.ProjectID, job.EndpointURL)
	now := time.Now().UTC()
	if state, ok := e.endpointGuardCache.Get(endpointKey, now); ok {
		cached := dispatchPrefetch{
			circuitAllowed: state.CircuitAllowed,
			circuitRetryAt: state.CircuitRetryAt,
			healthScore:    state.HealthScore,
			healthAllowed:  state.HealthAllowed,
		}
		if e.shouldLoadAdaptiveTimeoutStats(policy) {
			cached.adaptiveStats, _ = e.getJobHealthStats(ctx, job.ProjectID, job.ID, now)
		}
		return cached
	}

	var result dispatchPrefetch
	reads := make([]func(), 0, 3)
	reads = append(reads, func() {
		result.circuitAllowed, result.circuitRetryAt, result.circuitErr = e.store.CanDispatchEndpoint(
			ctx,
			endpointKey,
			now,
		)
	}, func() { e.prefetchEndpointHealth(ctx, endpointKey, &result) })
	if e.shouldLoadAdaptiveTimeoutStats(policy) {
		reads = append(reads, func() {
			result.adaptiveStats, _ = e.getJobHealthStats(ctx, job.ProjectID, job.ID, now)
		})
	}
	readTogether(ctx, reads)
	if !result.healthProbe && result.circuitErr == nil && result.healthErr == nil {
		e.endpointGuardCache.SetAllowed(endpointKey, now, dispatch.GuardState{
			CircuitAllowed: result.circuitAllowed,
			CircuitRetryAt: result.circuitRetryAt,
			HealthScore:    result.healthScore,
			HealthAllowed:  result.healthAllowed,
		})
	}
	return result
}

// readTogether runs the reads of one dispatch at the same time and returns when all have
// ended. The first one runs on the goroutine of the caller, so a single read starts none.
//
// Every read runs, also under a ctx that has ended: a read that tick skipped would leave its
// result empty without an error, and the run would be held, or sent without its secrets. So
// the reads use the ctx of the caller, and the group gets one that cannot end. Only a panic
// leaves out the reads that have not started. It is raised again here once the others ended,
// and the executor recovers it and fails that run.
func readTogether(ctx context.Context, reads []func()) {
	if len(reads) == 0 {
		return
	}
	if len(reads) == 1 {
		reads[0]()
		return
	}
	_, err := tick.Run(context.WithoutCancel(ctx), tick.NoLimit, func(_ context.Context, g *tick.Group) (tick.None, error) {
		for _, read := range reads[1:] {
			g.Go("dispatch read", func(context.Context) (tick.None, error) {
				read()
				return tick.None{}, nil
			})
		}
		reads[0]()
		return tick.None{}, nil
	})
	if err != nil {
		panic(err)
	}
}

// prefetchEndpointHealth fills in the endpoint's health. An unhealthy endpoint is allowed
// one probe at a time.
func (e *Executor) prefetchEndpointHealth(ctx context.Context, endpointKey string, result *dispatchPrefetch) {
	result.healthScore, result.healthAllowed, result.healthErr = e.healthScorer.CheckHealth(ctx, endpointKey)
	if result.healthErr != nil || result.healthAllowed {
		return
	}
	claimed, claimErr := e.healthScorer.ClaimProbe(ctx, endpointKey)
	switch {
	case claimErr != nil:
		result.healthErr = claimErr
	case claimed:
		result.healthAllowed = true
		result.healthProbe = true
	}
}

func (e *Executor) shouldLoadAdaptiveTimeoutStats(policy executionPolicy) bool {
	return e != nil && e.adaptiveTimeoutEnabled && policy.timeoutSecs > 0 && !policy.timeoutFromTrigger
}

func (e *Executor) checkEndpointGuards(
	ctx context.Context,
	run *domain.JobRun,
	job *domain.Job,
	prefetch dispatchPrefetch,
) bool {
	if prefetch.circuitErr != nil {
		e.logger.Error(
			"circuit breaker check failed",
			"run_id", run.ID,
			"job_id", run.JobID,
			"endpoint", httputil.RedactURLForLog(job.EndpointURL),
			"error", prefetch.circuitErr,
		)
		e.handleSystemFailureWithJob(ctx, run, job, "circuit breaker unavailable")
		return false
	}
	if !prefetch.circuitAllowed {
		gate := dispatch.EndpointKey(job.ProjectID, job.EndpointURL)
		e.holdAtGate(ctx, run, gate, "endpoint circuit breaker open", prefetch.circuitRetryAt)
		return false
	}
	if prefetch.healthErr != nil {
		e.logger.Warn(
			"health score check failed, proceeding with dispatch",
			"run_id", run.ID,
			"endpoint", httputil.RedactURLForLog(job.EndpointURL),
			"error", prefetch.healthErr,
		)
		return true
	}
	if prefetch.healthAllowed {
		return true
	}
	e.logger.Info(
		"endpoint unhealthy, holding run until its gate opens",
		"run_id", run.ID,
		"endpoint", httputil.RedactURLForLog(job.EndpointURL),
		"health_score", prefetch.healthScore.HealthScore,
	)
	probeAt := time.Now().Add(domain.EndpointProbeCooldown)
	gate := dispatch.EndpointKey(job.ProjectID, job.EndpointURL)
	e.holdAtGate(ctx, run, gate, "endpoint health score below threshold", &probeAt)
	return false
}
