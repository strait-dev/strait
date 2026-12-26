package health

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/telemetry"
)

// Defaults of SamplerConfig.
const (
	DefaultSampleInterval = 2 * time.Second
	DefaultSampleTimeout  = 2 * time.Second
)

// SamplerConfig sets how often the checks run. Zero values take the defaults.
type SamplerConfig struct {
	Interval time.Duration
	// Timeout bounds one pass over the checks.
	Timeout time.Duration
	// Now is the clock, for tests.
	Now func() time.Time
}

// Sampler runs a registry's checks on its own schedule and keeps the result, so
// that a probe costs one read however slow a dependency is and however many
// probes arrive.
type Sampler struct {
	registry *Registry
	interval time.Duration
	timeout  time.Duration
	// maxAge is how old a verdict may be before it counts as no verdict.
	maxAge time.Duration
	now    func() time.Time

	latest    atomic.Pointer[sample]
	first     chan struct{}
	firstOnce sync.Once

	// loops is nil until Start.
	loops *tick.Scope
}

type sample struct {
	result CheckResult
	taken  time.Time
}

// NewSampler returns a sampler of registry. It runs nothing until Start.
func NewSampler(registry *Registry, cfg SamplerConfig) *Sampler {
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultSampleInterval
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultSampleTimeout
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Sampler{
		registry: registry,
		interval: cfg.Interval,
		timeout:  cfg.Timeout,
		// Two missed passes, each allowed its full timeout.
		maxAge: 2 * (cfg.Interval + cfg.Timeout),
		now:    cfg.Now,
		first:  make(chan struct{}),
	}
}

// Timeout bounds one pass, and so the longest a first verdict takes.
func (s *Sampler) Timeout() time.Duration { return s.timeout }

// Start samples now and then every interval, until Stop or the end of ctx. Call it
// once. A pass that panics gives no verdict, and the next one runs.
func (s *Sampler) Start(ctx context.Context) {
	s.loops = tick.Open(ctx, 1)
	registration := s.observeAge()
	s.loops.Go("health-sampler", func(ctx context.Context) (tick.None, error) {
		defer func() {
			if registration != nil {
				_ = registration.Unregister()
			}
		}()
		ticker := time.NewTicker(s.interval)
		defer ticker.Stop()
		for {
			telemetry.RunRecovered("health sampler", func() { s.Sample(ctx) })
			select {
			case <-ctx.Done():
				return tick.None{}, nil
			case <-ticker.C:
			}
		}
	})
}

// Stop ends the sampling that Start began and waits for it. Without a Start it does
// nothing, and a second call is safe.
func (s *Sampler) Stop() {
	if s.loops == nil {
		return
	}
	s.loops.Cancel()
	if err := s.loops.Close(context.Background()); err != nil {
		slog.Error("health sampler failed", "error", err)
	}
}

// Sample runs the checks once and keeps the result.
func (s *Sampler) Sample(ctx context.Context) {
	checkCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	result := s.registry.CheckAll(checkCtx)
	if ctx.Err() != nil {
		// Stopping, not a verdict on the dependencies.
		return
	}
	previous := s.latest.Swap(&sample{result: result, taken: s.now()})
	s.firstOnce.Do(func() { close(s.first) })
	logChange(ctx, previous, result)
}

// Last is the newest verdict. It never runs a check or waits, which is what a
// liveness probe needs. The second result is false before the first pass.
func (s *Sampler) Last() (CheckResult, bool) {
	latest := s.latest.Load()
	if latest == nil {
		return CheckResult{}, false
	}
	return s.current(latest), true
}

// Verdict is the newest verdict, waiting for the first pass until ctx ends.
func (s *Sampler) Verdict(ctx context.Context) CheckResult {
	select {
	case <-s.first:
	default:
		select {
		case <-s.first:
		case <-ctx.Done():
			return unsampled("no health sample yet")
		}
	}
	return s.current(s.latest.Load())
}

func (s *Sampler) current(latest *sample) CheckResult {
	if s.now().Sub(latest.taken) > s.maxAge {
		return unsampled("health sample is stale")
	}
	result := latest.result
	result.Components = append([]ComponentResult(nil), result.Components...)
	return result
}

func unsampled(reason string) CheckResult {
	return CheckResult{
		Status:     StatusDown,
		Components: []ComponentResult{{Name: "health_sampler", Status: StatusDown, Error: reason}},
	}
}

func (s *Sampler) observeAge() metric.Registration {
	meter := otel.Meter("strait/health")
	age, err := meter.Float64ObservableGauge("strait_health_sample_age_seconds",
		metric.WithDescription("Age of the health verdict that probes read"))
	if err != nil {
		return nil
	}
	registration, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		if latest := s.latest.Load(); latest != nil {
			o.ObserveFloat64(age, s.now().Sub(latest.taken).Seconds())
		}
		return nil
	}, age)
	if err != nil {
		return nil
	}
	return registration
}

// logChange records a change of the overall status once, not once per pass.
func logChange(ctx context.Context, previous *sample, result CheckResult) {
	before := StatusUp
	if previous != nil {
		before = previous.result.Status
	}
	if result.Status == before {
		return
	}
	var failing []string
	for _, c := range result.Components {
		if c.Status != StatusUp {
			failing = append(failing, c.Name+": "+c.Error)
		}
	}
	level := slog.LevelWarn
	if result.Status == StatusUp {
		level = slog.LevelInfo
	}
	slog.Log(ctx, level, "health status changed", "from", before, "to", result.Status, "failing", strings.Join(failing, "; "))
}
