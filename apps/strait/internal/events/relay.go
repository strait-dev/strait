package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

const (
	defaultBatchSize = 500
	// defaultTimelinePageSize bounds the timeline rows the export holds at once. A
	// run keeps at most 10,001, so a batch of finished runs can have millions.
	defaultTimelinePageSize = 5000
	// defaultPollInterval is how long an idle relay waits for a wake before it
	// looks for itself. A wake can be lost, and the write-to-dashboard bar of one
	// second must hold without it.
	defaultPollInterval = 250 * time.Millisecond
	// defaultPassSpacing is the least time between the starts of two passes of a
	// busy relay. Every run writes several events, each in a transaction of its own,
	// and a pass per wake reads one or two of them and pays the fence read, the list
	// read and the mark for it. Waiting this long lets those events gather, so a pass
	// takes a batch. It is also the most it adds to the delivery of an event that
	// commits while the relay is busy; an event that commits after the relay has been
	// idle this long is picked up at once.
	defaultPassSpacing = 35 * time.Millisecond
	// defaultExportInterval spaces the analytics inserts, so the store takes a
	// few larger batches and not many small ones.
	defaultExportInterval = 2 * time.Second
	maxBackoff            = 5 * time.Minute

	// lagAlertAfter is the age of the oldest unpublished event that means the
	// relay is behind or gone.
	lagAlertAfter = 60 * time.Second
	// exportLagAlertAfter is the age of the oldest unexported event that means the
	// analytics store is down or too slow. Retention stops at 6 hours, and the outbox
	// keeps every event until it is exported, so an operator has to hear of it first.
	exportLagAlertAfter = 15 * time.Minute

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

	Realtime Realtime
	Cache    CacheInvalidator
	// Barrier writes the barriers of the cache events whose staleness is a risk
	// to access: a removed permission, a revoked key. A nil Barrier leaves them to
	// the best-effort Cache message.
	Barrier BarrierWriter
	// Permissions clears a project whose roles changed. Without it the relay asks
	// every API server to clear the project.
	Permissions ProjectClearer
	// BarrierPassBudget bounds the time one pass spends writing barriers and
	// clearing projects while it holds its transaction. Zero means twice barrierTimeout.
	BarrierPassBudget time.Duration
	SLO               SLOWaker
	Analytics         Analytics
	// ExportConfigured says the installation exports to analytics, also when this
	// process could not reach the store as it started and has no Analytics. Its events
	// then wait for a process that can export them. Without it, and with no Analytics,
	// a published event counts as exported and may be deleted.
	ExportConfigured bool
	Drain            LogDrain

	// WebhookMaxAttempts is the attempt limit written on webhook deliveries.
	WebhookMaxAttempts int

	BatchSize int
	// TimelinePageSize is how many timeline rows the analytics export reads and
	// inserts at a time.
	TimelinePageSize int
	// PollInterval is the longest an idle relay waits for a wake. It also spaces
	// the attempts to lead and to reconnect.
	PollInterval time.Duration
	// PassSpacing is the least time between the starts of two passes that follow a
	// wake. Zero means defaultPassSpacing, and a negative value turns the spacing
	// off. It never delays the first pass after the relay has been idle that long, a
	// pass that continues a backlog, or the leader's keepalive.
	PassSpacing time.Duration
	// ExportInterval is how often published events are copied to analytics.
	ExportInterval time.Duration
	MaxAttempts    int
	Logger         *slog.Logger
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
	if cfg.TimelinePageSize <= 0 {
		cfg.TimelinePageSize = defaultTimelinePageSize
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.PassSpacing == 0 {
		cfg.PassSpacing = defaultPassSpacing
	}
	cfg.PassSpacing = max(cfg.PassSpacing, 0)
	if cfg.ExportInterval <= 0 {
		cfg.ExportInterval = defaultExportInterval
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = deadletter.OutboxAttempts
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
	beside := tick.Open(ctx, tick.NoLimit) // two loops at most
	defer func() {
		// Also after a panic of the loop below, which goes on to the caller once the others have
		// stopped. They recover each pass and end only with the context, so their errors say nothing.
		beside.Cancel()
		_ = beside.Close(context.WithoutCancel(ctx))
	}()
	start := func(name string, loop func(context.Context)) {
		beside.Go(name, func(ctx context.Context) (tick.None, error) {
			loop(ctx)
			return tick.None{}, nil
		})
	}
	start("outbox monitor", r.monitor)
	if r.cfg.Analytics != nil {
		start("outbox export", r.export)
	}
	for ctx.Err() == nil {
		if err := r.session(ctx); err != nil && ctx.Err() == nil {
			r.cfg.Logger.Warn("outbox relay session ended, reconnecting", "error", err)
		}
		r.fence.Store(0)
		sleep(ctx, r.cfg.PollInterval)
	}
	return nil
}

// Drain takes over from any running relay and publishes everything that is due.
// The server runs Run; tests use Drain to publish at a known point.
func (r *Relay) Drain(ctx context.Context) error {
	fence, err := r.takeFence(ctx)
	if err != nil {
		return err
	}
	return r.drain(ctx, fence, nil, true)
}

// session holds one database session: it waits to lead, then publishes until the
// session breaks or another relay takes over.
func (r *Relay) session(ctx context.Context) error {
	listener, err := r.cfg.Dial(ctx)
	if err != nil {
		return err
	}
	defer r.closeListener(ctx, listener)

	leader, err := r.awaitLeadership(ctx, listener)
	if err != nil || !leader {
		return err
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
	return r.lead(ctx, listener, fence)
}

func (r *Relay) closeListener(ctx context.Context, listener Listener) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), listenerCloseWait)
	defer cancel()
	if err := listener.Close(closeCtx); err != nil {
		r.cfg.Logger.Debug("close outbox listener", "error", err)
	}
}

// awaitLeadership tries to lead until it does. It reports false once ctx is canceled.
func (r *Relay) awaitLeadership(ctx context.Context, listener Listener) (bool, error) {
	for {
		leader, err := listener.TryLead(ctx)
		if err != nil || leader {
			return leader, err
		}
		if !sleep(ctx, r.cfg.PollInterval) {
			return false, nil
		}
	}
}

// lead publishes until the session breaks, ctx is canceled or another relay takes over.
func (r *Relay) lead(ctx context.Context, listener Listener, fence int64) error {
	var maintained, busySince time.Time
	for {
		if time.Since(maintained) >= maintainInterval {
			r.maintain(ctx)
			maintained = time.Now()
		}
		started := time.Now()
		scanned, drainErr := r.drainCounting(ctx, fence, listener.Keepalive, false)
		if scanned > 0 {
			busySince = started
		}
		if errors.Is(drainErr, errFenced) {
			return drainErr
		}
		if drainErr != nil && ctx.Err() == nil {
			r.cfg.Logger.ErrorContext(ctx, "outbox relay pass failed", "error", drainErr)
		}
		// The pause comes before the wait and not after it: notifications that arrive
		// meanwhile stay on the session, so the wait takes them together and the pass
		// that follows reads every event they announce. Paused after the wait, the
		// same notifications would wake one more pass that finds nothing new.
		//
		// It is measured from the last drain that found events. A drain that found
		// none, woken by the notification of an event an earlier pass had already
		// read, does not begin a pause of its own, or an idle relay would hold back
		// the next event for it.
		//
		// The relay holds no transaction here, so the fence and the barrier are not
		// held up; the pause is shorter than the keepalive interval, and the wait
		// that follows pings the session if it has been quiet.
		if pause := r.cfg.PassSpacing - time.Since(busySince); pause > 0 && !sleep(ctx, pause) {
			return ctx.Err()
		}
		if err := listener.Wait(ctx, r.cfg.PollInterval); err != nil {
			return err
		}
	}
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

// drain runs passes for as long as they find events, since more may have
// committed while one ran. between, when set, runs before each further pass, so
// a long backlog does not leave the leader's session quiet.
//
// A pass that read fewer events than a batch, and set none aside, took everything
// that was due. A leader's session stops there unless untilEmpty is set: whatever
// committed after that read has sent a notification, which the session reads
// before it waits, so the pass that would only confirm the end is not made.
// Relay.Drain has no session to notify it and runs until a pass finds nothing.
func (r *Relay) drain(ctx context.Context, fence int64, between func(context.Context) error, untilEmpty bool) error {
	_, err := r.drainCounting(ctx, fence, between, untilEmpty)
	return err
}

// drainCounting is drain, and also returns how many events its passes read in all.
func (r *Relay) drainCounting(ctx context.Context, fence int64, between func(context.Context) error, untilEmpty bool) (int, error) {
	scanned := 0
	for ctx.Err() == nil {
		result, err := r.pass(ctx, fence)
		if err != nil {
			return scanned, err
		}
		scanned += result.scanned
		if result.scanned == 0 || (!untilEmpty && !result.more) {
			return scanned, nil
		}
		if between != nil {
			if err := between(ctx); err != nil {
				return scanned, fmt.Errorf("keep outbox leadership: %w", err)
			}
		}
	}
	return scanned, ctx.Err()
}

type aggregateKey struct{ projectID, kind, id string }

// handled is what a pass did with its events.
type handled struct {
	delivered []*batchEvent
	failed    []failedDelivery
}

type failedDelivery struct {
	event store.OutboxEvent
	cause error
}

// passResult is what one pass found.
type passResult struct {
	// scanned is how many events the pass read.
	scanned int
	// more is true when events due now may be left: the pass read a whole batch,
	// or set some aside for the next one.
	more bool
}

// pass publishes one batch in one transaction and reports how many events it
// found. It publishes or defers at least the first one it reads, so a drain
// ends once nothing is due.
func (r *Relay) pass(ctx context.Context, fence int64) (passResult, error) {
	var batch publishedBatch
	err := r.cfg.Store.InTx(ctx, func(tx Store) error {
		return r.publishBatch(ctx, tx, fence, &batch)
	})
	if err != nil {
		return passResult{}, fmt.Errorf("publish outbox batch: %w", err)
	}
	r.afterCommit(ctx, batch)
	return passResult{scanned: batch.scanned, more: batch.scanned >= r.cfg.BatchSize || batch.setAside > 0}, nil
}

// publishedBatch is what a pass's transaction leaves for after the commit.
type publishedBatch struct {
	scanned  int
	setAside int
	done     handled
	forward  []domain.AuditEvent
}

// publishBatch is the transaction of a pass.
func (r *Relay) publishBatch(ctx context.Context, tx Store, fence int64, out *publishedBatch) error {
	if err := tx.EnterPlatformScope(ctx); err != nil {
		return err
	}
	if err := holdFence(ctx, tx, fence); err != nil {
		return err
	}
	batch, err := tx.ListPendingOutboxEvents(ctx, relayScope, r.cfg.BatchSize)
	if err != nil || len(batch) == 0 {
		return err
	}
	out.scanned = len(batch)

	events, announced := r.admit(batch)
	out.setAside = len(batch) - len(events)
	if events, err = r.plan(ctx, tx, events); err != nil {
		return err
	}
	// Read before anything is written, so that no chain is locked meanwhile.
	// An event that announces entries has no rows of its own and so cannot
	// fail: this pass delivers it.
	if out.forward, err = announcedEntries(ctx, tx, announced); err != nil {
		return err
	}
	var triedTogether bool
	if slices.ContainsFunc(events, func(e *batchEvent) bool { return e.entry != nil }) {
		ok, err := r.passAppendingLast(ctx, tx, events, &out.done)
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		triedTogether = true
	}
	if out.done, err = r.write(ctx, tx, events, triedTogether); err != nil {
		return err
	}
	outcomes := r.outcomes(ctx, out.done)
	r.broadcast(ctx, out.done.delivered)
	return tx.MarkOutboxEvents(ctx, relayScope, outcomes, !r.awaitsExport())
}

// afterCommit counts what a committed pass delivered and forwards its Record entries.
func (r *Relay) afterCommit(ctx context.Context, batch publishedBatch) {
	delivered := batch.done.delivered
	if len(delivered) > 0 {
		outboxMetrics().published.Add(ctx, int64(len(delivered)))
		recordCounted(ctx, delivered)
		r.wakeSLOs(delivered)
	}
	for i := range batch.forward {
		r.cfg.Drain.Enqueue(batch.forward[i])
	}
	if r.cfg.Drain == nil {
		return
	}
	// The entries this pass appended were written without a record.appended
	// event, so they are forwarded from here, once the pass has committed.
	for _, e := range delivered {
		if e.entry != nil {
			r.cfg.Drain.Enqueue(*e.entry)
		}
	}
}

// awaitsExport says if a published event is still to be exported, by this process or another.
func (r *Relay) awaitsExport() bool {
	return r.cfg.Analytics != nil || r.cfg.ExportConfigured
}

// outcomes is what the pass records for each event it handled.
func (r *Relay) outcomes(ctx context.Context, done handled) []store.OutboxOutcome {
	outcomes := make([]store.OutboxOutcome, 0, len(done.delivered)+len(done.failed))
	for _, e := range done.delivered {
		outcomes = append(outcomes, store.OutboxOutcome{
			ID: e.event.ID, Attempts: e.event.Attempts,
			// The export would only mark it, and a second write of the row costs
			// more than the first.
			ExportDone: r.awaitsExport() && e.exportsNothing(),
		})
	}
	for i := range done.failed {
		outcomes = append(outcomes, r.failure(ctx, done.failed[i].event, done.failed[i].cause))
	}
	return outcomes
}

// passAppendingLast handles the events so that the Record append is the last write of the pass's
// transaction. An append locks the head of each chain it adds to until the transaction ends, so
// whatever runs after it (the barriers, the broadcast, the mark) lengthens every other appender's
// wait. The broadcast goes out before the append, which keeps its guarantee: a pass that does not
// commit leaves its events unmarked, so the next pass broadcasts them again.
//
// It reports false, having left no write behind, when anything in it fails: the caller then
// writes the events one at a time, where one that cannot be written leaves nothing of itself
// behind and holds back only its own aggregate. The events it broadcast before failing are
// broadcast again then, which a consumer already tolerates.
func (r *Relay) passAppendingLast(ctx context.Context, tx Store, events []*batchEvent, out *handled) (bool, error) {
	var done handled
	err := tx.InTx(ctx, func(savepoint Store) error {
		started := time.Now()
		if err := writeRows(ctx, savepoint, false, events...); err != nil {
			return err
		}
		var settleErr error
		if done, settleErr = r.settle(ctx, events, started, nil); settleErr != nil {
			return settleErr
		}
		r.broadcast(ctx, done.delivered)
		if err := savepoint.MarkOutboxEvents(ctx, relayScope, r.outcomes(ctx, done), !r.awaitsExport()); err != nil {
			return err
		}
		return appendEntries(ctx, savepoint, events)
	})
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		r.cfg.Logger.Warn("handling a pass with the append last failed, writing one event at a time",
			"events", len(events), "error", describe(err))
		return false, nil
	}
	*out = done
	return true, nil
}

// write writes the rows of the events. They go in together, under one savepoint
// and with one statement per table. When any of that fails, the events are
// written one at a time, each under its own savepoint, so one that cannot be
// written leaves nothing of itself behind and holds back itself and the later
// events of its aggregate, and no other.
func (r *Relay) write(ctx context.Context, tx Store, events []*batchEvent, triedTogether bool) (handled, error) {
	started := time.Now()
	apart := triedTogether
	if !triedTogether && slices.ContainsFunc(events, (*batchEvent).writes) {
		err := tx.InTx(ctx, func(savepoint Store) error {
			return writeRows(ctx, savepoint, true, events...)
		})
		if err != nil {
			if ctx.Err() != nil {
				return handled{}, ctx.Err()
			}
			r.cfg.Logger.Warn("writing the rows of a pass together failed, writing one event at a time",
				"events", len(events), "error", describe(err))
			apart = true
		}
	}

	var apartFn func(*batchEvent) error
	if apart {
		apartFn = func(e *batchEvent) error { return writeApart(ctx, tx, e) }
	}
	return r.settle(ctx, events, started, apartFn)
}

// settle decides, event by event, which were delivered and which failed. A failure holds back the
// later events of its aggregate. apart, when set, writes an event's rows on its own.
func (r *Relay) settle(ctx context.Context, events []*batchEvent, started time.Time, apart func(*batchEvent) error) (handled, error) {
	done := handled{delivered: make([]*batchEvent, 0, len(events))}
	blocked := make(map[aggregateKey]bool)
	barriers := barrierPass{budget: r.cfg.BarrierPassBudget, cleared: make(map[string]bool)}
	if barriers.budget <= 0 {
		barriers.budget = 2 * barrierTimeout
	}
	for _, e := range events {
		if blocked[e.aggregate()] {
			continue
		}
		err := e.err
		if err == nil {
			err = r.writeBarrier(ctx, e.stale, &barriers)
		}
		switch {
		case apart != nil && err == nil && e.writes():
			err = apart(e)
		case e.fansOut():
			// The event's rows went in with everyone's, so its span covers that.
			endFannedOutDelivery(ctx, e, err, started)
		}
		if err != nil {
			if ctx.Err() != nil {
				return handled{}, ctx.Err()
			}
			blocked[e.aggregate()] = true
			done.failed = append(done.failed, failedDelivery{event: e.event, cause: err})
			continue
		}
		done.delivered = append(done.delivered, e)
	}
	return done, nil
}

// endFannedOutDelivery closes the span of an event whose rows went in with the
// batch, recording the batch's error when that event failed.
func endFannedOutDelivery(ctx context.Context, e *batchEvent, err error, started time.Time) {
	_, span := otel.Tracer("strait").Start(publisherTrace(ctx, e.event), deliverSpanName,
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithTimestamp(started))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// barrierPass is what one pass has used of its barrier writes.
type barrierPass struct {
	// down is set once a write failed, or the budget ran out.
	down bool
	// budget is how long the pass may spend writing barriers in all, and spent
	// how long it has.
	budget, spent time.Duration
	// cleared are the projects cleared in the pass. Every change of the pass was
	// committed before it began, so one clearing covers them all.
	cleared map[string]bool
}

// writeBarrier makes the shared cache refuse what a cache event made stale: it
// writes the entry's barrier, or clears the project whose roles changed. Once one
// write in a pass has failed, the rest of the pass does not try: Redis is down
// for all of them, and each try would hold the pass's transaction for a timeout.
// A Redis that answers slowly is held to the same bound: when the writes of the
// pass have used up the pass's budget, the rest wait for the next pass, so the
// transaction is not held for the sum of the slow answers.
func (r *Relay) writeBarrier(ctx context.Context, stale *staleEntry, pass *barrierPass) error {
	write := r.barrierFor(stale, pass)
	if write == nil {
		return nil
	}
	if pass.down || pass.spent >= pass.budget {
		pass.down = true
		return &sinkError{sink: sinkBarrier, err: errBarrierSkipped}
	}
	ctx, cancel := context.WithTimeout(ctx, min(barrierTimeout, pass.budget-pass.spent))
	defer cancel()
	started := time.Now()
	err := write(ctx)
	pass.spent += time.Since(started)
	if err != nil {
		pass.down = true
		return &sinkError{sink: sinkBarrier, err: err}
	}
	return nil
}

// barrierFor returns the write that a stale entry needs, or nil when it needs
// none.
func (r *Relay) barrierFor(stale *staleEntry, pass *barrierPass) func(context.Context) error {
	switch {
	case stale == nil:
		return nil
	case stale.clearedAs != "" && r.cfg.Permissions != nil:
		if pass.cleared[stale.key] {
			stale.namespace = stale.clearedAs
			return nil
		}
		return func(ctx context.Context) error {
			if err := r.cfg.Permissions.ClearProject(ctx, stale.key); err != nil {
				return err
			}
			pass.cleared[stale.key] = true
			stale.namespace = stale.clearedAs
			return nil
		}
	case r.cfg.Barrier != nil:
		return func(ctx context.Context) error {
			version := stale.version
			if stale.clocked {
				version = max(version, time.Now().UnixNano())
			}
			return r.cfg.Barrier.WriteBarrier(ctx, stale.namespace, stale.key, version)
		}
	default:
		return nil
	}
}

var errBarrierSkipped = errors.New("an earlier barrier in the pass failed")

// writeRows writes what the events call for, one statement per table. With withAudit the Record
// append comes last: it locks the head of each chain it adds to until the pass commits.
func writeRows(ctx context.Context, tx Store, withAudit bool, events ...*batchEvent) error {
	rows := collectSinkRows(events)
	if len(rows.webhooks) > 0 {
		if err := tx.CreateOutboxWebhookDeliveries(ctx, relayScope, rows.webhooks); err != nil {
			return &sinkError{sink: sinkWebhook, err: err}
		}
	}
	if len(rows.notifications) > 0 {
		if err := tx.CreateOutboxNotificationDeliveries(ctx, relayScope, rows.notifications); err != nil {
			return &sinkError{sink: sinkNotification, err: err}
		}
	}
	if len(rows.samples) > 0 {
		if err := tx.FoldJobRunStats(ctx, relayScope, rows.samples); err != nil {
			return &sinkError{sink: sinkJobStats, err: err}
		}
	}
	if len(rows.drainRuns) > 0 {
		if err := tx.CreateOutboxLogDrainRuns(ctx, relayScope, rows.drainRuns); err != nil {
			return &sinkError{sink: sinkLogDrain, err: err}
		}
	}
	if withAudit {
		return appendEntries(ctx, tx, events)
	}
	return nil
}

// sinkRows are the rows a set of events calls for, apart from the Record entries.
type sinkRows struct {
	webhooks      []store.OutboxWebhookDelivery
	notifications []domain.NotificationDelivery
	drainRuns     []store.OutboxLogDrainRun
	samples       []store.JobRunSample
}

func collectSinkRows(events []*batchEvent) sinkRows {
	var rows sinkRows
	for _, e := range events {
		rows.webhooks = append(rows.webhooks, e.webhooks...)
		rows.notifications = append(rows.notifications, e.notifications...)
		if e.sample != nil {
			rows.samples = append(rows.samples, *e.sample)
		}
		if e.drainRun != nil {
			rows.drainRuns = append(rows.drainRuns, *e.drainRun)
		}
	}
	return rows
}

// appendEntries appends the Record entries of the events in one statement per chain.
func appendEntries(ctx context.Context, tx Store, events []*batchEvent) error {
	var entries []*domain.AuditEvent
	for _, e := range events {
		if e.entry != nil {
			entries = append(entries, e.entry)
		}
	}
	if len(entries) == 0 {
		return nil
	}
	if err := tx.AppendAuditEventsUnannounced(ctx, entries...); err != nil {
		return &sinkError{sink: sinkAudit, err: err}
	}
	return nil
}

// writeApart writes one event's rows under their own savepoint.
func writeApart(ctx context.Context, tx Store, e *batchEvent) (err error) {
	ctx, span := otel.Tracer("strait").Start(publisherTrace(ctx, e.event), deliverSpanName,
		trace.WithSpanKind(trace.SpanKindConsumer))
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()

	return tx.InTx(ctx, func(savepoint Store) error {
		return writeRows(ctx, savepoint, true, e)
	})
}

// deliverSpanName names the span of one event's delivery.
const deliverSpanName = "events.Deliver"

// publisherTrace is ctx in the trace of whoever published the event.
func publisherTrace(ctx context.Context, event store.OutboxEvent) context.Context {
	if event.TraceContext == "" {
		return ctx
	}
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{traceparentHeader: event.TraceContext})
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
	if failed != nil && failed.sink == sinkBarrier {
		// A barrier is never given up on: the entry it is for stays readable until
		// it is written, and the change is already committed, so writing it again
		// is safe.
		next := time.Now().Add(min(backoff(outcome.Attempts), barrierMaxBackoff))
		outcome.NextAttemptAt = &next
		r.cfg.Logger.Error("cache barrier not written; the stale entry stays readable until it is",
			"event_id", event.ID, "topic", event.Topic, "project_id", event.ProjectID,
			"attempts", outcome.Attempts, "error", outcome.Error)
		return outcome
	}
	if deadletter.Exhausted(outcome.Attempts, r.cfg.MaxAttempts) {
		outcome.Failed = true
		r.cfg.Logger.ErrorContext(ctx, "outbox event given up on", "event_id", event.ID, "topic", event.Topic,
			"project_id", event.ProjectID, "attempts", outcome.Attempts, "error", outcome.Error)
		return outcome
	}
	next := time.Now().Add(backoff(outcome.Attempts))
	outcome.NextAttemptAt = &next
	r.cfg.Logger.WarnContext(ctx, "outbox event delivery failed", "event_id", event.ID, "topic", event.Topic,
		"project_id", event.ProjectID, "attempts", outcome.Attempts, "error", outcome.Error)
	return outcome
}

// maxBackoffDoublings is past maxBackoff, and keeps the shift from overflowing.
const maxBackoffDoublings = 16

// backoff doubles from one second.
func backoff(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	if attempts > maxBackoffDoublings {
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
	if failed, ok := errors.AsType[*sinkError](err); ok {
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
		telemetry.RunRecovered("outbox monitor", func() { r.checkBacklog(ctx) })
	}
}

func (r *Relay) checkBacklog(ctx context.Context) {
	var backlog store.OutboxBacklog
	err := r.cfg.Store.InTx(ctx, func(tx Store) error {
		if err := tx.EnterPlatformScope(ctx); err != nil {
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
	if backlog.OldestUnexportedAge > exportLagAlertAfter {
		r.cfg.Logger.Error("analytics export is behind, outbox events are kept until it catches up",
			"oldest_unexported_seconds", int(backlog.OldestUnexportedAge.Seconds()), "export_configured", r.awaitsExport(),
			"exporter_running", r.cfg.Analytics != nil)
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
