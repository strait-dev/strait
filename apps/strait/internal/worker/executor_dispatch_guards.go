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

// endpointDispatchBatchReader is the store's one-round-trip endpoint setup read.
// Stores that do not implement it keep the separate concurrent reads.
type endpointDispatchBatchReader interface {
	ReadEndpointDispatch(ctx context.Context, endpointKey string, now time.Time, projectID, jobID string, since time.Time) (store.EndpointDispatchRead, error)
}

func (e *Executor) prefetchDispatchGuards(
	ctx context.Context,
	job *domain.Job,
	policy executionPolicy,
) dispatchPrefetch {
	endpointKey := dispatch.EndpointKey(job.ProjectID, job.EnvironmentID, job.EndpointURL)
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

	adaptive := e.shouldLoadAdaptiveTimeoutStats(policy)
	if reader, ok := e.store.(endpointDispatchBatchReader); ok {
		if result, ok := e.readEndpointDispatchGuards(ctx, reader, endpointKey, job, now, adaptive); ok {
			e.cacheAllowedEndpointGuards(endpointKey, now, result)
			return result
		}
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
	if adaptive {
		reads = append(reads, func() {
			result.adaptiveStats, _ = e.getJobHealthStats(ctx, job.ProjectID, job.ID, now)
		})
	}
	readTogether(ctx, reads)
	e.cacheAllowedEndpointGuards(endpointKey, now, result)
	return result
}

// readEndpointDispatchGuards reads circuit, endpoint health and, when no health
// cache is configured, the adaptive job window in one store round trip. It
// reports false when the batched read is unavailable or fails, so the caller
// can run the single reads and keep each one's error handling.
func (e *Executor) readEndpointDispatchGuards(
	ctx context.Context,
	reader endpointDispatchBatchReader,
	endpointKey string,
	job *domain.Job,
	now time.Time,
	adaptive bool,
) (dispatchPrefetch, bool) {
	var (
		jobID string
		since time.Time
	)
	if adaptive && e.jobHealthCache == nil {
		jobID = job.ID
		since = now.Add(-24 * time.Hour)
	}
	read, err := reader.ReadEndpointDispatch(ctx, endpointKey, now, job.ProjectID, jobID, since)
	if err != nil {
		return dispatchPrefetch{}, false
	}
	result := dispatchPrefetch{
		circuitAllowed: read.CircuitAllowed,
		circuitRetryAt: read.CircuitRetryAt,
	}
	result.healthScore, result.healthAllowed = healthScoreDecision(endpointKey, read.HealthScore)
	if !result.healthAllowed {
		claimed, claimErr := e.healthScorer.ClaimProbe(ctx, endpointKey)
		switch {
		case claimErr != nil:
			result.healthErr = claimErr
		case claimed:
			result.healthAllowed = true
			result.healthProbe = true
		}
	}
	if adaptive {
		if jobID != "" {
			result.adaptiveStats = read.JobHealth
		} else {
			result.adaptiveStats, _ = e.getJobHealthStats(ctx, job.ProjectID, job.ID, now)
		}
	}
	return result, true
}

func healthScoreDecision(endpointKey string, score *domain.EndpointHealthScore) (*domain.EndpointHealthScore, bool) {
	if score == nil {
		return &domain.EndpointHealthScore{
			EndpointURL:  endpointKey,
			HealthScore:  100.0,
			SuccessRate:  1.0,
			LatencyScore: 1.0,
		}, true
	}
	return score, score.HealthScore >= healthScoreUnhealthy
}

func (e *Executor) cacheAllowedEndpointGuards(endpointKey string, now time.Time, result dispatchPrefetch) {
	if result.healthProbe || result.circuitErr != nil || result.healthErr != nil {
		return
	}
	e.endpointGuardCache.SetAllowed(endpointKey, now, dispatch.GuardState{
		CircuitAllowed: result.circuitAllowed,
		CircuitRetryAt: result.circuitRetryAt,
		HealthScore:    result.healthScore,
		HealthAllowed:  result.healthAllowed,
	})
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
		e.deferRun(ctx, run, lookupDeferredReason)
		return false
	}
	if !prefetch.circuitAllowed {
		gate := dispatch.EndpointKey(job.ProjectID, job.EnvironmentID, job.EndpointURL)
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
	gate := dispatch.EndpointKey(job.ProjectID, job.EnvironmentID, job.EndpointURL)
	e.holdAtGate(ctx, run, gate, "endpoint health score below threshold", &probeAt)
	return false
}
