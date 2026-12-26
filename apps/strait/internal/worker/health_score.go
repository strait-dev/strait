package worker

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"strait/internal/domain"
)

const (
	// EWMA smoothing factor: lower values weight history more heavily.
	ewmaAlpha = 0.1

	// Health score thresholds.
	healthScoreUnhealthy = domain.EndpointUnhealthyScore
	healthScoreDegraded  = 60.0

	// Throttle factor: reduce concurrency to 25% for degraded endpoints.
	degradedConcurrencyFactor = 0.25

	// Score component weights.
	weightSuccessRate = 0.5
	weightTimeoutRate = 0.3
	weightLatency     = 0.2

	// endpointSampleStateLimit bounds the per-endpoint sampling maps. A process
	// that sees more distinct endpoints than this evicts stale entries first and
	// then the oldest arbitrary entries, so memory stays bounded.
	endpointSampleStateLimit = 4096
)

// HealthScoreStore defines the storage interface for endpoint health scores.
type HealthScoreStore interface {
	GetEndpointHealthScore(ctx context.Context, endpointURL string) (*domain.EndpointHealthScore, error)
	UpsertEndpointHealthScore(ctx context.Context, score *domain.EndpointHealthScore) error
	// ClaimEndpointHealthProbe admits one call to an unhealthy endpoint per
	// cooldown across all engine nodes.
	ClaimEndpointHealthProbe(ctx context.Context, endpointURL string, cooldown time.Duration) (bool, error)
	AtomicRecordHealthResult(
		ctx context.Context,
		endpointURL string,
		successVal, timeoutVal, errorVal, latencyVal, alpha float64,
		weightSuccess, weightTimeout, weightLatency float64,
		lastLatencyMs float64,
	) (*domain.EndpointHealthScore, error)
}

// DispatchResult captures the outcome of a dispatch for health score calculation.
type DispatchResult struct {
	EndpointURL  string
	Success      bool
	TimedOut     bool
	LatencyMs    float64
	JobTimeoutMs float64
}

// HealthScorer calculates and manages endpoint health scores using EWMA.
type HealthScorer struct {
	store                 HealthScoreStore
	probeCooldown         time.Duration
	successSampleInterval time.Duration
	successMu             sync.Mutex
	lastSuccess           map[string]time.Time
	skipped               map[string]skippedSuccesses
}

// skippedSuccesses are the successes of an endpoint that sampling has not
// written yet.
type skippedSuccesses struct {
	count      int
	latencySum float64
}

type HealthScorerOption func(*HealthScorer)

func WithHealthSuccessSampleInterval(interval time.Duration) HealthScorerOption {
	return func(hs *HealthScorer) {
		if interval > 0 {
			hs.successSampleInterval = interval
			hs.lastSuccess = make(map[string]time.Time)
			hs.skipped = make(map[string]skippedSuccesses)
		}
	}
}

// WithHealthProbeCooldown sets how long an unhealthy endpoint stays closed to
// traffic before one probe call is admitted. Zero disables probing, which leaves
// an unhealthy endpoint closed until its score is changed some other way.
func WithHealthProbeCooldown(cooldown time.Duration) HealthScorerOption {
	return func(hs *HealthScorer) {
		hs.probeCooldown = cooldown
	}
}

// NewHealthScorer creates a new HealthScorer.
func NewHealthScorer(store HealthScoreStore, opts ...HealthScorerOption) *HealthScorer {
	hs := &HealthScorer{store: store}
	for _, opt := range opts {
		opt(hs)
	}
	return hs
}

// RecordResult updates the health score for an endpoint based on a dispatch result.
// It pre-computes the raw signal values in Go and delegates the EWMA computation
// to an atomic SQL statement that prevents lost updates under concurrent writes.
//
// With success sampling, a success inside the interval is counted and not
// written. The next write carries it, so the score reads as if every result had
// been written.
func (hs *HealthScorer) RecordResult(ctx context.Context, result DispatchResult) (*domain.EndpointHealthScore, error) {
	successVal, timeoutVal, errorVal, latencyVal := healthSignals(result)

	if result.Success && hs.skipSampledSuccess(result.EndpointURL, latencyVal, time.Now()) {
		return nil, nil //nolint:nilnil // a sampled-out success writes no score
	}
	if !result.Success {
		hs.clearSampledSuccess(result.EndpointURL)
	}

	alpha := ewmaAlpha
	if pending := hs.takeSkippedSuccesses(result.EndpointURL); pending.count > 0 {
		// One EWMA step that equals the skipped successes followed by this
		// result: earlier is the weight those successes had before it.
		earlier := (1 - ewmaAlpha) * (1 - math.Pow(1-ewmaAlpha, float64(pending.count)))
		alpha = ewmaAlpha + earlier
		fold := func(skipped, current float64) float64 {
			return (earlier*skipped + ewmaAlpha*current) / alpha
		}
		successVal = fold(1, successVal)
		timeoutVal = fold(0, timeoutVal)
		errorVal = fold(0, errorVal)
		latencyVal = fold(pending.latencySum/float64(pending.count), latencyVal)
	}

	score, err := hs.store.AtomicRecordHealthResult(
		ctx,
		result.EndpointURL,
		successVal, timeoutVal, errorVal, latencyVal, alpha,
		weightSuccessRate, weightTimeoutRate, weightLatency,
		result.LatencyMs,
	)
	if err != nil {
		if result.Success {
			hs.clearSampledSuccess(result.EndpointURL)
		}
		return nil, fmt.Errorf("record health result: %w", err)
	}

	// A success from an endpoint that is still unhealthy is the half-open probe
	// answering. Lift the score to the unhealthy threshold so the endpoint is open
	// again, throttled like any degraded endpoint, and recovers by the EWMA from
	// there instead of earning each step back with one probe per cooldown.
	if result.Success && score.HealthScore < healthScoreUnhealthy {
		score.HealthScore = healthScoreUnhealthy
		if upsertErr := hs.store.UpsertEndpointHealthScore(ctx, score); upsertErr != nil {
			return nil, fmt.Errorf("lift recovered endpoint health: %w", upsertErr)
		}
	}

	return score, nil
}

// healthSignals turns one dispatch result into the values the averages take in.
// timeout_rate counts timeouts only: a failure that is not a timeout (HTTP 5xx,
// connection refused) is tracked in the separate error_rate.
func healthSignals(result DispatchResult) (success, timeout, failure, latency float64) {
	if !result.Success {
		if result.TimedOut {
			return 0, 1, 0, 0
		}
		return 0, 0, 1, 0
	}
	if result.JobTimeoutMs > 0 {
		return 1, 0, 0, 1.0 - math.Min(1.0, result.LatencyMs/result.JobTimeoutMs)
	}
	// No timeout configured: preserve existing latency score by using 1.0
	// (the default initial value). The EWMA will keep it stable.
	return 1, 0, 0, 1
}

// CheckHealth retrieves the current health status for an endpoint.
// Returns the health score and whether the endpoint is allowed to receive traffic.
func (hs *HealthScorer) CheckHealth(ctx context.Context, endpointURL string) (*domain.EndpointHealthScore, bool, error) {
	score, err := hs.store.GetEndpointHealthScore(ctx, endpointURL)
	if err != nil {
		return nil, false, fmt.Errorf("get endpoint health score: %w", err)
	}

	// No score recorded yet: endpoint is healthy by default.
	if score == nil {
		return &domain.EndpointHealthScore{
			EndpointURL:  endpointURL,
			HealthScore:  100.0,
			SuccessRate:  1.0,
			LatencyScore: 1.0,
		}, true, nil
	}

	// Unhealthy endpoints are blocked.
	if score.HealthScore < healthScoreUnhealthy {
		return score, false, nil
	}

	return score, true, nil
}

// ClaimProbe reports whether this caller may send the one probe call that an
// unhealthy endpoint is owed. Only one caller across all engine nodes wins per
// cooldown. A store error is returned so the caller can fail open.
func (hs *HealthScorer) ClaimProbe(ctx context.Context, endpointURL string) (bool, error) {
	if hs == nil || hs.probeCooldown <= 0 {
		return false, nil
	}
	claimed, err := hs.store.ClaimEndpointHealthProbe(ctx, endpointURL, hs.probeCooldown)
	if err != nil {
		return false, fmt.Errorf("claim health probe: %w", err)
	}
	return claimed, nil
}

func (hs *HealthScorer) skipSampledSuccess(endpointURL string, latencyVal float64, now time.Time) bool {
	if hs == nil || hs.successSampleInterval <= 0 || endpointURL == "" {
		return false
	}
	hs.successMu.Lock()
	defer hs.successMu.Unlock()
	if hs.lastSuccess == nil {
		hs.lastSuccess = make(map[string]time.Time)
	}
	last, ok := hs.lastSuccess[endpointURL]
	if !ok {
		hs.pruneSampledSuccessLocked(now)
	}
	if ok && now.Sub(last) < hs.successSampleInterval {
		pending := hs.skipped[endpointURL]
		pending.count++
		pending.latencySum += latencyVal
		hs.skipped[endpointURL] = pending
		return true
	}
	hs.lastSuccess[endpointURL] = now
	return false
}

// pruneSampledSuccessLocked keeps the sampling maps bounded. Caller holds
// hs.successMu. It drops entries older than two sampling intervals, then halves
// the map when it is still at its limit, so pruning does not run on every call.
func (hs *HealthScorer) pruneSampledSuccessLocked(now time.Time) {
	if len(hs.lastSuccess) < endpointSampleStateLimit {
		return
	}
	staleBefore := now.Add(-2 * hs.successSampleInterval)
	for endpoint, last := range hs.lastSuccess {
		if last.Before(staleBefore) {
			delete(hs.lastSuccess, endpoint)
			delete(hs.skipped, endpoint)
		}
	}
	for endpoint := range hs.lastSuccess {
		if len(hs.lastSuccess) <= endpointSampleStateLimit/2 {
			return
		}
		delete(hs.lastSuccess, endpoint)
		delete(hs.skipped, endpoint)
	}
}

func (hs *HealthScorer) clearSampledSuccess(endpointURL string) {
	if hs == nil || endpointURL == "" || hs.successSampleInterval <= 0 {
		return
	}
	hs.successMu.Lock()
	defer hs.successMu.Unlock()
	delete(hs.lastSuccess, endpointURL)
}

func (hs *HealthScorer) takeSkippedSuccesses(endpointURL string) skippedSuccesses {
	hs.successMu.Lock()
	defer hs.successMu.Unlock()
	pending := hs.skipped[endpointURL]
	delete(hs.skipped, endpointURL)
	return pending
}

// ThrottledConcurrency returns the effective max concurrency for a given
// endpoint based on its health score. A maxConcurrency of 0 means "no limit"
// and is returned unchanged.
func ThrottledConcurrency(score *domain.EndpointHealthScore, maxConcurrency int) int {
	if maxConcurrency <= 0 {
		return maxConcurrency
	}
	if score == nil || score.HealthScore > healthScoreDegraded {
		return maxConcurrency
	}

	if score.HealthScore < healthScoreUnhealthy {
		return 0
	}

	// Degraded: scale concurrency proportionally between 25% and 100%.
	ratio := (score.HealthScore - healthScoreUnhealthy) / (healthScoreDegraded - healthScoreUnhealthy)
	factor := degradedConcurrencyFactor + ratio*(1.0-degradedConcurrencyFactor)
	throttled := int(math.Ceil(float64(maxConcurrency) * factor))
	return max(throttled, 1)
}

// ewma computes an Exponentially Weighted Moving Average.
func ewma(prev, current, alpha float64) float64 {
	return alpha*current + (1-alpha)*prev
}
