package scheduler

import (
	"context"
	"log/slog"
	"time"

	"strait/internal/telemetry"
)

const (
	defaultDelayedPollerBatchLimit        = 1000
	defaultDelayedPollerMaxBatchesPerTick = 16
)

// PollerStore is the subset of store operations needed by DelayedPoller.
type PollerStore interface {
	RunActivator
	// NextRunDelay returns how long until the next delayed run, retry or snooze
	// is due, zero or less when one is due now, and false when there is none.
	NextRunDelay(ctx context.Context) (time.Duration, bool, error)
}

// RunActivator releases the runs whose time has come.
type RunActivator interface {
	ActivateDueRuns(ctx context.Context, limit int) (int64, error)
}

// DelayedPoller releases delayed runs, retries and snoozes when they come due. It
// sleeps until the next due time it knows of, and looks at least once an interval
// for the ones written since.
type DelayedPoller struct {
	store             PollerStore
	promoter          RunActivator
	logger            *slog.Logger
	metrics           *telemetry.Metrics
	interval          time.Duration
	batchLimit        int
	maxBatchesPerTick int
}

// NewDelayedPoller creates a new delayed run poller.
func NewDelayedPoller(s PollerStore, logger *slog.Logger, interval time.Duration) *DelayedPoller {
	if interval <= 0 {
		interval = time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &DelayedPoller{
		store:             s,
		logger:            logger,
		interval:          interval,
		batchLimit:        defaultDelayedPollerBatchLimit,
		maxBatchesPerTick: defaultDelayedPollerMaxBatchesPerTick,
	}
}

// WithMetrics records the runs the poller queues.
func (p *DelayedPoller) WithMetrics(m *telemetry.Metrics) *DelayedPoller {
	p.metrics = m
	return p
}

// WithPromoter overrides the store used for delayed-run activation. PgQue
// provides the atomic promote+emit path used by production wiring.
func (p *DelayedPoller) WithPromoter(promoter RunActivator) *DelayedPoller {
	if promoter != nil {
		p.promoter = promoter
	}
	return p
}

// WithBatchLimit sets the maximum delayed runs promoted by one store call.
func (p *DelayedPoller) WithBatchLimit(limit int) *DelayedPoller {
	if limit > 0 {
		p.batchLimit = limit
	}
	return p
}

// WithMaxBatchesPerTick bounds the catch-up work of one pass. What is still due
// after it is taken by the next pass, which follows at once.
func (p *DelayedPoller) WithMaxBatchesPerTick(limit int) *DelayedPoller {
	if limit > 0 {
		p.maxBatchesPerTick = limit
	}
	return p
}

// Job activates the delayed runs that came due.
func (p *DelayedPoller) Job() Job {
	wait := p.interval
	return Job{
		Name: "poller", Interval: p.interval, AtStart: true, Logger: p.logger,
		Pass: func(ctx context.Context) error {
			wait = p.interval
			if p.poll(ctx) {
				wait = p.untilNextRun(ctx)
			}
			return nil
		},
		Next: func() time.Duration { return wait },
	}
}

// untilNextRun is how long the poller may sleep: until the next run is due, or
// one interval when none is known.
func (p *DelayedPoller) untilNextRun(ctx context.Context) time.Duration {
	delay, ok, err := p.store.NextRunDelay(ctx)
	if err != nil {
		if ctx.Err() == nil {
			p.logger.Warn("reading the next due run failed", "error", err)
		}
		return p.interval
	}
	if !ok {
		return p.interval
	}
	return delay
}

// poll releases what is due and reports whether the pass went through. After a
// pass that failed, the next one waits a whole interval.
func (p *DelayedPoller) poll(ctx context.Context) bool {
	var total int64
	var promoter RunActivator = p.store
	if p.promoter != nil {
		promoter = p.promoter
	}
	for range p.maxBatchesPerTick {
		if err := ctx.Err(); err != nil {
			return false
		}
		activated, err := promoter.ActivateDueRuns(ctx, p.batchLimit)
		if err != nil {
			p.logger.Error("failed to activate due runs", "error", err, "activated_before_error", total)
			return false
		}
		total += activated
		if p.metrics != nil {
			p.metrics.PollerRunsQueued.Add(ctx, activated)
		}
		if activated < int64(p.batchLimit) {
			break
		}
	}
	if total > 0 {
		p.logger.Debug("activated delayed runs", "count", total)
	}
	return true
}
