package scheduler

import (
	"context"
	"log/slog"
	"time"

	"strait/internal/store"
	"strait/internal/telemetry"
)

// Release of the runs whose time has come: scheduled runs, retries and snoozes.
//
// One process at a time leads. It releases what is due a batch at a time, then sleeps until the
// next due time it knows of, or until a commit that makes a run due sooner wakes it. The wake can
// be lost, so it also looks once an interval. The loop runs on the timer pool, so neither claims
// nor API requests can take its connections.
//
// The lock keeps the other processes from looking for work the leader takes, and no run depends
// on it: a batch checks each run's state on the row it locked. A process that does not lead
// therefore releases what is overdue by an interval, which covers a leader that is frozen but
// whose session the server has not ended yet. specs/activation models all of it.

// defaultDelayedPollerBatchLimit is how many runs of each kind one transaction releases.
const defaultDelayedPollerBatchLimit = 1000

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

// DueRunSession is the server session a leader holds its lock with. An error of
// Keepalive or Wait means the session is gone, and the lock with it.
type DueRunSession interface {
	Keepalive(ctx context.Context) error
	// Wait returns after timeout, or sooner when a run was made due soon.
	Wait(ctx context.Context, timeout time.Duration) error
	Close(ctx context.Context) error
}

var _ DueRunSession = (*store.TimerSession)(nil)

// DueRunLead asks to lead. It reports false when another process leads.
type DueRunLead func(ctx context.Context) (DueRunSession, bool, error)

// DelayedPoller releases delayed runs, retries and snoozes when they come due.
type DelayedPoller struct {
	store      PollerStore
	promoter   RunActivator
	lead       DueRunLead
	logger     *slog.Logger
	metrics    *telemetry.Metrics
	interval   time.Duration
	batchLimit int

	// askedAt, lookedAt and checkedInAt are when the loop last asked to lead, looked
	// and checked in. Only the loop touches them.
	askedAt     time.Time
	lookedAt    time.Time
	checkedInAt time.Time
}

// NewDelayedPoller creates a new delayed run poller. It looks at least once an
// interval, and at least as often as the horizon of the wake on runs assumes.
func NewDelayedPoller(s PollerStore, logger *slog.Logger, interval time.Duration) *DelayedPoller {
	if interval <= 0 || interval > store.TimerIdleInterval {
		interval = store.TimerIdleInterval
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &DelayedPoller{
		store:      s,
		logger:     logger,
		interval:   interval,
		batchLimit: defaultDelayedPollerBatchLimit,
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

// WithLead lets the poller lead. Without it the poller releases only what is
// overdue by an interval.
func (p *DelayedPoller) WithLead(lead DueRunLead) *DelayedPoller {
	p.lead = lead
	return p
}

// WithBatchLimit sets the maximum delayed runs promoted by one store call.
func (p *DelayedPoller) WithBatchLimit(limit int) *DelayedPoller {
	if limit > 0 {
		p.batchLimit = limit
	}
	return p
}

// Run leads when it can and releases due runs until ctx ends.
func (p *DelayedPoller) Run(ctx context.Context) {
	p.logger.Info("scheduler job started", "job", "poller", "interval", p.interval)
	defer p.logger.Info("scheduler job stopping", "job", "poller")
	for ctx.Err() == nil {
		session, leads := p.tryLead(ctx)
		if leads {
			p.releaseAsLeader(ctx, session)
			if err := session.Close(ctx); err != nil {
				p.logger.Warn("due run session close failed", "error", err)
			}
		} else if wait := p.look(ctx, p.interval); wait == 0 {
			continue
		}
		sleepContext(ctx, p.interval)
	}
}

// tryLead asks to lead. Each question dials the database, so a short interval does
// not make it more frequent.
func (p *DelayedPoller) tryLead(ctx context.Context) (DueRunSession, bool) {
	if p.lead == nil || (!p.askedAt.IsZero() && time.Since(p.askedAt) < store.TimerIdleInterval) {
		return nil, false
	}
	p.askedAt = time.Now()
	session, leads, err := p.lead(ctx)
	if err != nil && ctx.Err() == nil {
		p.logger.Warn("due run leadership failed", "error", err)
	}
	return session, leads && err == nil
}

// releaseAsLeader releases runs as they come due until ctx ends or the leader's
// session is lost.
func (p *DelayedPoller) releaseAsLeader(ctx context.Context, session DueRunSession) {
	lost := func(err error) {
		if ctx.Err() == nil {
			p.logger.Warn("due run session lost", "error", err)
		}
	}
	for ctx.Err() == nil {
		// A leader that releases without pause sends nothing on its own session.
		if err := session.Keepalive(ctx); err != nil {
			lost(err)
			return
		}
		wait := p.look(ctx, 0)
		if wait == 0 {
			continue
		}
		if err := session.Wait(ctx, wait); err != nil {
			lost(err)
			return
		}
		// A stream of wakes or of due runs is taken in groups.
		sleepContext(ctx, minJobWait-time.Since(p.lookedAt))
	}
}

// look releases a batch when a run is overdue by at least grace, and returns how
// long to wait before the next look: zero after a full batch, which likely left
// more. It checks in once an interval.
func (p *DelayedPoller) look(ctx context.Context, grace time.Duration) (wait time.Duration) {
	pass := func() error {
		var err error
		wait, err = p.releaseDue(ctx, grace)
		return err
	}
	var err error
	if p.checkedInAt.IsZero() || time.Since(p.checkedInAt) >= p.interval {
		p.checkedInAt = time.Now()
		err = runSchedulerCycleCheckInWithError(ctx, p.interval, pass)
	} else {
		err = pass()
	}
	p.lookedAt = time.Now()
	if err != nil {
		if ctx.Err() == nil {
			p.logger.Error("releasing due runs failed", "error", err)
		}
		return p.interval
	}
	return wait
}

func (p *DelayedPoller) releaseDue(ctx context.Context, grace time.Duration) (time.Duration, error) {
	delay, found, err := p.store.NextRunDelay(ctx)
	if err != nil {
		return 0, err
	}
	if !found {
		return p.interval, nil
	}
	if delay > -grace {
		return min(max(delay, minJobWait), p.interval), nil
	}
	var promoter RunActivator = p.store
	if p.promoter != nil {
		promoter = p.promoter
	}
	released, err := promoter.ActivateDueRuns(ctx, p.batchLimit)
	if err != nil {
		return 0, err
	}
	if p.metrics != nil {
		p.metrics.PollerRunsQueued.Add(ctx, released)
	}
	if released >= int64(p.batchLimit) {
		return 0, nil
	}
	return minJobWait, nil
}
