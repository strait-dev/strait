package scheduler

import (
	"context"
	"log/slog"
	"time"

	"strait/internal/queue"
)

// BackpressureTokenSampler is the minimal surface of *queue.Backpressure
// consumed by the BackpressureSampler scheduler component. Extracted to
// an interface so tests can inject a fake without spinning up Postgres.
type BackpressureTokenSampler interface {
	LowestAvailableTokens(ctx context.Context) (tokens int64, ok bool, err error)
}

// BackpressureSampler periodically reads the lowest per-project backpressure
// token balance and records it on strait.queue.backpressure_tokens_available.
// The gauge has no project label, so it holds one value for all projects.
// Without this loop the gauge has no producer and dashboards render
// empty, even though the token-bucket state is being maintained
// correctly in project_rate_limits.
type BackpressureSampler struct {
	sampler  BackpressureTokenSampler
	metrics  *queue.QueueMetrics
	interval time.Duration
	logger   *slog.Logger
}

// NewBackpressureSampler builds a sampler. When interval <= 0 the
// component returns nil; callers should treat that as "disabled" and
// skip registration. A nil sampler or metrics struct is also treated as
// disabled so wiring is tolerant of partial configuration in tests.
func NewBackpressureSampler(sampler BackpressureTokenSampler, metrics *queue.QueueMetrics, interval time.Duration) *BackpressureSampler {
	if sampler == nil {
		return nil
	}
	if metrics == nil {
		return nil
	}
	if interval <= 0 {
		return nil
	}
	return &BackpressureSampler{
		sampler:  sampler,
		metrics:  metrics,
		interval: interval,
		logger:   slog.Default(),
	}
}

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
	lowest, ok, err := s.sampler.LowestAvailableTokens(ctx)
	if err != nil {
		s.logger.Warn("backpressure sampler: failed to sample tokens", "error", err)
		return
	}
	if !ok || s.metrics.BackpressureTokensAvailable == nil {
		return
	}
	s.metrics.BackpressureTokensAvailable.Record(ctx, lowest)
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
