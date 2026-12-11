package scheduler

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"time"

	"strait/internal/queue"
)

// maxBackpressureSampleN is a hard cap on the number of token balances read per
// tick.
const maxBackpressureSampleN = 1000

// BackpressureTokenSampler is the minimal surface of *queue.Backpressure
// consumed by the BackpressureSampler scheduler component. Extracted to
// an interface so tests can inject a fake without spinning up Postgres.
type BackpressureTokenSampler interface {
	SampleAvailableTokens(ctx context.Context, sampleN int) ([]queue.TokenSample, error)
}

// BackpressureSampler periodically reads per-project backpressure token
// balances and records the lowest on strait.queue.backpressure_tokens_available.
// The gauge has no project label, so it holds one value for all projects.
// Without this loop the gauge has no producer and dashboards render
// empty, even though the token-bucket state is being maintained
// correctly in project_rate_limits.
type BackpressureSampler struct {
	sampler  BackpressureTokenSampler
	metrics  *queue.QueueMetrics
	interval time.Duration
	sampleN  int
	logger   *slog.Logger
}

// NewBackpressureSampler builds a sampler. When interval <= 0 the
// component returns nil; callers should treat that as "disabled" and
// skip registration. A nil sampler or metrics struct is also treated as
// disabled so wiring is tolerant of partial configuration in tests.
func NewBackpressureSampler(sampler BackpressureTokenSampler, metrics *queue.QueueMetrics, interval time.Duration, sampleN int) *BackpressureSampler {
	if sampler == nil {
		return nil
	}
	if metrics == nil {
		return nil
	}
	if interval <= 0 {
		return nil
	}
	if sampleN <= 0 {
		sampleN = 100
	}
	if sampleN > maxBackpressureSampleN {
		sampleN = maxBackpressureSampleN
	}
	return &BackpressureSampler{
		sampler:  sampler,
		metrics:  metrics,
		interval: interval,
		sampleN:  sampleN,
		logger:   slog.Default(),
	}
}

// Run blocks until ctx is cancelled, sampling once per interval.
// Job samples the backpressure tokens. On a nil sampler, which a disabled
// config gives, it has no pass and is not registered.
func (s *BackpressureSampler) Job() Job {
	if s == nil {
		return Job{}
	}
	return Job{
		Name: "backpressure_sampler", Loop: "backpressure_sampler", Interval: s.interval, Logger: s.logger,
		Pass: func(ctx context.Context) error {
			s.sampleOnce(ctx)
			return nil
		},
	}
}

// sampleOnce is exported-for-test via the exported Tick helper.
func (s *BackpressureSampler) sampleOnce(ctx context.Context) {
	samples, err := s.sampler.SampleAvailableTokens(ctx, s.sampleN)
	if err != nil {
		s.logger.Warn("backpressure sampler: failed to sample tokens", "error", err)
		return
	}
	if s.metrics.BackpressureTokensAvailable == nil || len(samples) == 0 {
		return
	}
	lowest := slices.MinFunc(samples, func(a, b queue.TokenSample) int {
		return cmp.Compare(a.Tokens, b.Tokens)
	})
	s.metrics.BackpressureTokensAvailable.Record(ctx, lowest.Tokens)
}

// Tick runs a single sampling pass. Exposed for deterministic unit
// tests that drive the loop manually instead of waiting on a real
// ticker.
func (s *BackpressureSampler) Tick(ctx context.Context) {
	if s == nil {
		return
	}
	s.sampleOnce(ctx)
}
