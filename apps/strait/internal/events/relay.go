package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/sourcegraph/conc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	defaultBatchSize    = 500
	defaultPollInterval = 2 * time.Second
	// defaultMaxAttempts is how often one event is tried before it is given up on.
	defaultMaxAttempts = 10
	maxBackoff         = 5 * time.Minute

	// lagAlertAfter is the age of the oldest unpublished event that means the
	// relay is behind or gone.
	lagAlertAfter   = 60 * time.Second
	monitorInterval = 15 * time.Second

	maintainInterval  = time.Hour
	partitionsAhead   = 7
	publishedKeptFor  = 24 * time.Hour
	failedKeptFor     = 14 * 24 * time.Hour
	listenerCloseWait = 5 * time.Second
)

// relayScope marks the statements the relay runs across projects.
var relayScope = store.NewSystemScope("event-relay")

// errFenced reports that another relay has taken over.
var errFenced = errors.New("events: relay fence is stale")

// Config wires a Relay. Store and Dial are required; a nil sink is off.
type Config struct {
	Store Store
	// Dial opens the relay's own session. It must reach PostgreSQL directly.
	Dial func(ctx context.Context) (Listener, error)

	Realtime  Realtime
	Cache     CacheInvalidator
	SLO       SLOWaker
	Analytics Analytics
	Drain     LogDrain

	// WebhookMaxAttempts is the attempt limit written on webhook deliveries.
	WebhookMaxAttempts int

	BatchSize    int
	PollInterval time.Duration
	MaxAttempts  int
	Logger       *slog.Logger
}

// Relay publishes committed outbox events. Run it on any number of nodes: one at
// a time holds the leader lock and publishes.
//
// Delivery is at least once. A pass that fails after reaching a sink repeats it,
// and consumers drop repeats by event id. The relay writes rows, publishes to
// Redis and ClickHouse and queues Record entries for the log drain; it never
// calls a customer endpoint.
type Relay struct {
	cfg Config
	// fence is the one this node leads with, and 0 while it does not lead.
	fence atomic.Int64
}

// NewRelay returns a relay with defaults for the unset limits.
func NewRelay(cfg Config) (*Relay, error) {
	if cfg.Store == nil || cfg.Dial == nil {
		return nil, errors.New("events: relay needs a store and a listener dialer")
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultBatchSize
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = defaultMaxAttempts
	}
	if cfg.WebhookMaxAttempts <= 0 {
		cfg.WebhookMaxAttempts = 3
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Relay{cfg: cfg}, nil
}

// Run publishes until ctx is canceled. A pass cut short by the cancellation
// rolls back, and its events are published by the next leader.
func (r *Relay) Run(ctx context.Context) error {
	var wg conc.WaitGroup
	wg.Go(func() { r.monitor(ctx) })
	if r.cfg.Analytics != nil {
		wg.Go(func() { r.export(ctx) })
	}
	for ctx.Err() == nil {
		if err := r.session(ctx); err != nil && ctx.Err() == nil {
			r.cfg.Logger.Warn("outbox relay session ended, reconnecting", "error", err)
		}
		r.fence.Store(0)
		sleep(ctx, r.cfg.PollInterval)
	}
	wg.Wait()
	return nil
}

// session holds one database session: it waits to lead, then publishes until the
// session breaks or another relay takes over.
func (r *Relay) session(ctx context.Context) error {
	listener, err := r.cfg.Dial(ctx)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), listenerCloseWait)
		defer cancel()
		if err := listener.Close(closeCtx); err != nil {
			r.cfg.Logger.Debug("close outbox listener", "error", err)
		}
	}()

	for {
		leader, err := listener.TryLead(ctx)
		if err != nil {
			return err
		}
		if leader {
			break
		}
		if !sleep(ctx, r.cfg.PollInterval) {
			return nil
		}
	}

	// Listen before the first drain, so an event committed during it still wakes
	// the relay.
	if err := listener.Listen(ctx); err != nil {
		return err
	}
	fence, err := listener.TakeFence(ctx, relayScope)
	if err != nil {
		return fmt.Errorf("take outbox relay fence: %w", err)
	}
	r.fence.Store(fence)
	r.cfg.Logger.Info("outbox relay is the leader", "fence", fence)

	var maintained time.Time
	for {
		if time.Since(maintained) >= maintainInterval {
			r.maintain(ctx)
			maintained = time.Now()
		}
		if err := r.drain(ctx, fence, listener.Keepalive); err != nil {
			if errors.Is(err, errFenced) {
				return err
			}
			if ctx.Err() == nil {
				r.cfg.Logger.Error("outbox relay pass failed", "error", err)
			}
		}
		if err := listener.Wait(ctx, r.cfg.PollInterval); err != nil {
			return err
		}
	}
}

// Drain takes over from any running relay and publishes everything that is due.
func (r *Relay) Drain(ctx context.Context) error {
	fence, err := r.takeFence(ctx)
	if err != nil {
		return err
	}
	return r.drain(ctx, fence, nil)
}

func (r *Relay) takeFence(ctx context.Context) (int64, error) {
	var fence int64
	err := r.cfg.Store.InTx(ctx, func(tx Store) error {
		var err error
		fence, err = tx.AcquireOutboxFence(ctx, relayScope)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("take outbox relay fence: %w", err)
	}
	return fence, nil
}

// holdFence refuses the transaction of a relay that has been replaced, and keeps
// any other relay from taking over until it ends.
func holdFence(ctx context.Context, tx Store, fence int64) error {
	held, err := tx.HoldOutboxFence(ctx, relayScope, fence)
	if err != nil {
		return err
	}
	if !held {
		return errFenced
	}
	return nil
}

// drain runs passes while they come back full. between, when set, runs before
// each further pass, so a long backlog does not leave the leader's session quiet.
func (r *Relay) drain(ctx context.Context, fence int64, between func(context.Context) error) error {
	for ctx.Err() == nil {
		scanned, err := r.pass(ctx, fence)
		if err != nil {
			return err
		}
		if scanned < r.cfg.BatchSize {
			return nil
		}
		if between != nil {
			if err := between(ctx); err != nil {
				return fmt.Errorf("keep outbox leadership: %w", err)
			}
		}
	}
	return ctx.Err()
}

type aggregateKey struct{ projectID, kind, id string }

// pass publishes one batch in one transaction. Each event's rows are written
// under a savepoint, so an event that fails leaves nothing of itself behind and
// does not hold up the others.
func (r *Relay) pass(ctx context.Context, fence int64) (int, error) {
	var (
		scanned   int
		delivered []store.OutboxEvent
		entries   []domain.AuditEvent
	)
	err := r.cfg.Store.InTx(ctx, func(tx Store) error {
		if err := tx.ClearProjectContext(ctx); err != nil {
			return err
		}
		if err := holdFence(ctx, tx, fence); err != nil {
			return err
		}
		batch, err := tx.ListPendingOutboxEvents(ctx, relayScope, r.cfg.BatchSize)
		if err != nil || len(batch) == 0 {
			return err
		}
		scanned = len(batch)

		fan, err := r.newFanout(ctx, tx, batch)
		if err != nil {
			return err
		}
		outcomes := make([]store.OutboxOutcome, 0, len(batch))
		delivered = make([]store.OutboxEvent, 0, len(batch))
		blocked := make(map[aggregateKey]bool)
		for _, event := range batch {
			key := aggregateKey{projectID: event.ProjectID, kind: event.AggregateType, id: event.AggregateID}
			if blocked[key] {
				continue
			}
			if err := r.deliver(ctx, tx, fan, event); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				blocked[key] = true
				outcomes = append(outcomes, r.failure(ctx, event, err))
				continue
			}
			outcomes = append(outcomes, store.OutboxOutcome{ID: event.ID, Attempts: event.Attempts})
			delivered = append(delivered, event)
		}
		r.broadcast(ctx, delivered)
		entries, err = r.announcedEntries(ctx, tx, delivered)
		if err != nil {
			return err
		}
		return tx.MarkOutboxEvents(ctx, relayScope, outcomes, r.cfg.Analytics == nil)
	})
	if err != nil {
		return 0, fmt.Errorf("publish outbox batch: %w", err)
	}
	if len(delivered) > 0 {
		outboxMetrics().published.Add(ctx, int64(len(delivered)))
		r.wakeSLOs(delivered)
	}
	for _, entry := range entries {
		r.cfg.Drain.Enqueue(entry)
	}
	return scanned, nil
}

// deliver writes the rows an event calls for, in a span that joins the trace of
// whoever published it.
func (r *Relay) deliver(ctx context.Context, tx Store, fan *fanout, event store.OutboxEvent) error {
	if !fan.writes(event) {
		return nil
	}
	if event.TraceContext != "" {
		ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": event.TraceContext})
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "events.Deliver", trace.WithSpanKind(trace.SpanKindConsumer))
	defer span.End()

	return tx.InTx(ctx, func(savepoint Store) error {
		return fan.write(ctx, savepoint, event)
	})
}

// failure decides what happens to an event whose delivery failed.
func (r *Relay) failure(ctx context.Context, event store.OutboxEvent, cause error) store.OutboxOutcome {
	outcome := store.OutboxOutcome{
		ID:       event.ID,
		Attempts: event.Attempts + 1,
		Error:    describe(cause),
	}
	var failed *sinkError
	if errors.As(cause, &failed) {
		recordSinkError(ctx, failed.sink)
	}
	if outcome.Attempts >= r.cfg.MaxAttempts {
		outcome.Failed = true
		r.cfg.Logger.Error("outbox event given up on", "event_id", event.ID, "topic", event.Topic,
			"project_id", event.ProjectID, "attempts", outcome.Attempts, "error", outcome.Error)
		return outcome
	}
	next := time.Now().Add(backoff(outcome.Attempts))
	outcome.NextAttemptAt = &next
	r.cfg.Logger.Warn("outbox event delivery failed", "event_id", event.ID, "topic", event.Topic,
		"project_id", event.ProjectID, "attempts", outcome.Attempts, "error", outcome.Error)
	return outcome
}

// backoff doubles from one second.
func backoff(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	if attempts > 16 {
		return maxBackoff
	}
	return min(time.Second<<(attempts-1), maxBackoff)
}

// sinkError names the sink a delivery failed at.
type sinkError struct {
	sink string
	err  error
}

func (e *sinkError) Error() string { return e.sink + ": " + e.err.Error() }

func (e *sinkError) Unwrap() error { return e.err }

// describe is what is stored in last_error and logged. An error's own text can
// repeat a payload, a secret or a URL with credentials, so only the sink and the
// kind of failure are kept.
func describe(err error) string {
	sink := "relay"
	var failed *sinkError
	if errors.As(err, &failed) {
		sink = failed.sink
	}
	switch code := store.SQLState(err); {
	case code != "":
		return sink + ": database error " + code
	case errors.Is(err, context.DeadlineExceeded):
		return sink + ": timed out"
	default:
		return sink + ": failed"
	}
}

// monitor reports the backlog. It runs on every node, leader or not, so a relay
// that stopped publishing is still noticed.
func (r *Relay) monitor(ctx context.Context) {
	for sleep(ctx, monitorInterval) {
		r.checkBacklog(ctx)
	}
}

func (r *Relay) checkBacklog(ctx context.Context) {
	var backlog store.OutboxBacklog
	err := r.cfg.Store.InTx(ctx, func(tx Store) error {
		if err := tx.ClearProjectContext(ctx); err != nil {
			return err
		}
		var err error
		backlog, err = tx.ReadOutboxBacklog(ctx, relayScope)
		return err
	})
	if err != nil {
		if ctx.Err() == nil {
			r.cfg.Logger.Warn("read outbox backlog", "error", err)
		}
		return
	}
	recordBacklog(ctx, backlog)
	if backlog.OldestAge > lagAlertAfter {
		r.cfg.Logger.Error("outbox relay is behind", "pending", backlog.Pending,
			"oldest_unpublished_seconds", int(backlog.OldestAge.Seconds()))
	}
}

// maintain creates the coming day partitions and drops the finished ones.
func (r *Relay) maintain(ctx context.Context) {
	now := time.Now()
	if err := r.cfg.Store.EnsureOutboxPartitions(ctx, relayScope, now, partitionsAhead); err != nil {
		r.cfg.Logger.Error("create outbox partitions", "error", err)
	}
	dropped, err := r.cfg.Store.PruneOutbox(ctx, relayScope, now.Add(-publishedKeptFor), now.Add(-failedKeptFor))
	if err != nil {
		r.cfg.Logger.Warn("prune outbox", "error", err)
		return
	}
	if dropped > 0 {
		r.cfg.Logger.Info("dropped outbox partitions", "count", dropped)
	}
}

// sleep waits for d and reports whether ctx is still live.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
