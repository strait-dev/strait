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

// errBatchAppend reports that the one append of a pass's audit entries failed.
var errBatchAppend = errors.New("events: append the audit entries of a pass")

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

// drain runs passes while they leave events due. between, when set, runs before
// each further pass, so a long backlog does not leave the leader's session quiet.
func (r *Relay) drain(ctx context.Context, fence int64, between func(context.Context) error) error {
	for ctx.Err() == nil {
		more, err := r.pass(ctx, fence)
		if err != nil {
			return err
		}
		if !more {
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

// handled is what one go over a batch did.
type handled struct {
	delivered []store.OutboxEvent
	failed    []failedDelivery
	// forward are the Record entries the delivered events announce.
	forward []domain.AuditEvent
	// deferred is set when events were left for the next pass.
	deferred bool
}

type failedDelivery struct {
	event store.OutboxEvent
	cause error
}

// pass publishes one batch in one transaction and reports whether events are
// still due.
func (r *Relay) pass(ctx context.Context, fence int64) (bool, error) {
	var (
		scanned int
		done    handled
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
		if done, err = r.handle(ctx, tx, fan, batch); err != nil {
			return err
		}
		outcomes := make([]store.OutboxOutcome, 0, len(done.delivered)+len(done.failed))
		for _, event := range done.delivered {
			outcomes = append(outcomes, store.OutboxOutcome{ID: event.ID, Attempts: event.Attempts})
		}
		for _, failed := range done.failed {
			outcomes = append(outcomes, r.failure(ctx, failed.event, failed.cause))
		}
		r.broadcast(ctx, done.delivered)
		return tx.MarkOutboxEvents(ctx, relayScope, outcomes, r.cfg.Analytics == nil)
	})
	if err != nil {
		return false, fmt.Errorf("publish outbox batch: %w", err)
	}
	if len(done.delivered) > 0 {
		outboxMetrics().published.Add(ctx, int64(len(done.delivered)))
		r.wakeSLOs(done.delivered)
	}
	for _, entry := range done.forward {
		r.cfg.Drain.Enqueue(entry)
	}
	return scanned >= r.cfg.BatchSize || done.deferred, nil
}

// handle writes the rows the batch's events call for. The audit entries of all of
// them go to the Record in one append at the end, so a chain's head is locked for
// the last statements of the pass and not for all of it. When that append fails,
// the batch is done again with each entry under its event's savepoint, so an entry
// that cannot be appended holds back its own event and no other.
func (r *Relay) handle(ctx context.Context, tx Store, fan *fanout, batch []store.OutboxEvent) (handled, error) {
	var done handled
	err := tx.InTx(ctx, func(together Store) error {
		var (
			entries []*domain.AuditEvent
			err     error
		)
		done, entries, err = r.deliverBatch(ctx, together, fan, batch, false)
		if err != nil || len(entries) == 0 {
			return err
		}
		if err := together.AppendAuditEvents(ctx, entries...); err != nil {
			return fmt.Errorf("%w: %w", errBatchAppend, err)
		}
		return nil
	})
	if !errors.Is(err, errBatchAppend) || ctx.Err() != nil {
		return done, err
	}
	r.cfg.Logger.Warn("append of a pass's audit entries failed, appending one event at a time",
		"events", len(batch), "error", describe(&sinkError{sink: sinkAudit, err: err}))
	done, _, err = r.deliverBatch(ctx, tx, fan, batch, true)
	return done, err
}

// deliverBatch delivers the batch in order. Each event's rows are written under a
// savepoint, so an event that fails leaves nothing of itself behind and holds back
// only the later events of its aggregate. With appendEach unset the audit entries
// of the delivered events are returned for the caller to append.
func (r *Relay) deliverBatch(ctx context.Context, tx Store, fan *fanout, batch []store.OutboxEvent, appendEach bool) (handled, []*domain.AuditEvent, error) {
	done := handled{delivered: make([]store.OutboxEvent, 0, len(batch))}
	var (
		entries   []*domain.AuditEvent
		announced []store.RecordRange
		forwarded int64
	)
	blocked := make(map[aggregateKey]bool)
	for _, event := range batch {
		key := aggregateKey{projectID: event.ProjectID, kind: event.AggregateType, id: event.AggregateID}
		if blocked[key] {
			continue
		}
		// One event can announce a whole batch of entries, so what a pass hands
		// the log drain is bounded by entries and not by events.
		appended, announces := r.announces(event)
		if announces {
			size := appended.LastSeq - appended.FirstSeq + 1
			if forwarded > 0 && forwarded+size > int64(r.cfg.BatchSize) {
				blocked[key], done.deferred = true, true
				continue
			}
			forwarded += size
		}
		entry, err := r.deliver(ctx, tx, fan, event, appendEach)
		if err != nil {
			if ctx.Err() != nil {
				return handled{}, nil, ctx.Err()
			}
			blocked[key] = true
			done.failed = append(done.failed, failedDelivery{event: event, cause: err})
			continue
		}
		if entry != nil {
			entries = append(entries, entry)
		}
		if announces {
			announced = append(announced, appended)
		}
		done.delivered = append(done.delivered, event)
	}
	forward, err := announcedEntries(ctx, tx, announced)
	if err != nil {
		return handled{}, nil, err
	}
	done.forward = forward
	return done, entries, nil
}

// deliver writes the rows an event calls for, in a span that joins the trace of
// whoever published it. With appendNow it also appends the event's audit entry;
// otherwise it returns the entry, if the event has one.
func (r *Relay) deliver(ctx context.Context, tx Store, fan *fanout, event store.OutboxEvent, appendNow bool) (*domain.AuditEvent, error) {
	if !fan.writes(event) {
		return nil, nil
	}
	if event.TraceContext != "" {
		ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": event.TraceContext})
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "events.Deliver", trace.WithSpanKind(trace.SpanKindConsumer))
	defer span.End()

	var entry *domain.AuditEvent
	err := tx.InTx(ctx, func(savepoint Store) error {
		var err error
		entry, err = fan.write(ctx, savepoint, event)
		if err != nil || entry == nil || !appendNow {
			return err
		}
		if err := savepoint.AppendAuditEvents(ctx, entry); err != nil {
			return &sinkError{sink: sinkAudit, err: err}
		}
		entry = nil
		return nil
	})
	if err != nil {
		return nil, err
	}
	return entry, nil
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
