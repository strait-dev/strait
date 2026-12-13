package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
)

// Alerting rules for this subsystem live in strait-dev/infra RUNBOOK.md
// §audit-emit-health. The in-code health probe that feeds those alerts
// is in internal/health/audit_probe.go.

// Audit events that do not join their request's transaction go through one group
// committer: a single goroutine that appends whatever waits in its queue to the
// Record, one insert per flush. A request hands its events over once it holds no
// transaction, so none writes on a second connection. While the queue is
// saturated a request also waits for its event to be committed, and while it is
// full for room, so no event is dropped. The one time a request writes its own
// events is when the committer has stopped.
//
// While the database is away the committer keeps the batch it holds and tries it
// again until the database answers, so the events wait in memory, in order. Only
// an event the Record refuses goes to the deadletter table.

// auditAsyncBufferSize is the capacity of the committer's queue.
// Large enough to absorb bursts on the job trigger hot path; small enough to
// avoid unbounded memory growth if the DB stalls.
const auditAsyncBufferSize = 16384

// auditAsyncBatchSize is the most events the drainer appends in one transaction.
// An append costs the same few round trips whatever its size, so a batch this
// large already makes the cost per event negligible, while the cap bounds the
// statement and how long the chains' heads stay locked against other writers.
const auditAsyncBatchSize = 256

// auditAsyncLinger is how long the drainer waits for more events once it holds a
// small batch. Every append locks the head of each chain it adds to, and takes a
// round trip for each of its statements, so one append per event at a few hundred
// events a second made the drainer and the outbox relay queue behind each other
// for the head of one project's chain. Waiting this long turns that into one
// append per window. The events are already queued in memory, so the wait adds to
// when an entry appears in the Record, not to what a crash loses, and a shutdown
// ends it at once.
const auditAsyncLinger = 20 * time.Millisecond

// auditAsyncLingerBelow is the batch size from which the drainer stops waiting:
// a batch this large already spreads an append's cost, and a backlog is not made
// to wait.
const auditAsyncLingerBelow = 64

// auditAsyncShutdownTimeout bounds how long Close() waits for the committer to
// flush pending events before it cancels their appends. A variable so tests that
// run the budget out need not wait for it.
var auditAsyncShutdownTimeout = 5 * time.Second

// auditShutdownSpillTimeout is the time the events left after a canceled drain
// share to reach the deadletter table, so a database that hangs cannot hold the
// shutdown.
const auditShutdownSpillTimeout = 2 * time.Second

// auditBackpressureWait bounds how long a request waits for the committer to
// write its event while the queue is saturated. The event stays queued when the
// wait ends. A variable so tests that run it out need not wait for it.
var auditBackpressureWait = 5 * time.Second

// auditWriteTimeout bounds one statement of an audit write.
const auditWriteTimeout = 10 * time.Second

// The mode label of an emitted entry: committed by the group committer, or by
// the request itself after the committer stopped.
const (
	auditModeAsync  = "async"
	auditModeDirect = "direct"
)

// auditDrainCancelGrace is how long Close waits for a canceled drainer before it
// logs that the drainer is still running.
const auditDrainCancelGrace = 500 * time.Millisecond

// auditRetryDelays is the wait before each further try of an append the Record
// did not take, about 1.25 seconds in all. After the last one the event goes to
// the audit_events_deadletter table. While the database is away the waits follow
// the same schedule and then repeat the last one, for as long as it takes.
//
// Overridable in tests via setAuditRetryDelaysForTest to avoid real-time
// sleeps in unit tests. Not exposed for production use.
var auditRetryDelays = []time.Duration{
	50 * time.Millisecond,
	200 * time.Millisecond,
	1 * time.Second,
}

// startAuditAsyncDrain initializes the async audit-emit infrastructure:
// a buffered channel and a single background goroutine that appends events to
// the Record. One drainer preserves the order of the HMAC chain even though
// requests are processed concurrently.
//
// drainCtx is a fresh cancellable context derived from Background. Per-event
// DB timeouts are derived from drainCtx so stopAuditAsyncDrain can cancel any
// straggling write after the queued backlog has been processed, bounding
// total shutdown time even when the per-event 10s timeout would otherwise
// dominate.
//
// The channel and done sentinel are assigned under auditAsyncMu so concurrent
// readers (e.g. the AuditDrainerQueueDepth observable gauge callback) cannot
// observe a torn pointer write.
func (s *Server) startAuditAsyncDrain() {
	bufSize := s.auditAsyncBufferSize
	if bufSize <= 0 {
		bufSize = auditAsyncBufferSize
	}
	ch := make(chan *domain.AuditEvent, bufSize)
	done := make(chan struct{})
	drainCtx, drainCancel := context.WithCancel(auditWriterContext())
	s.auditAsyncMu.Lock()
	if s.drainCancel != nil {
		s.drainCancel()
	}
	s.auditAsyncCh = ch
	s.auditAsyncDone = done
	s.drainCtx = drainCtx
	s.drainCancel = drainCancel
	s.auditAsyncMu.Unlock()
	s.auditAsyncLoop.Go(s.drainAuditAsync)
}

// drainAuditAsync runs in a dedicated goroutine. It appends what waits in
// auditAsyncCh in batches and exits once the channel is closed and fully drained.
//
// Every write runs inside a deferred recover so a panic over one event cannot
// kill the drainer and silently stop the audit log. An event whose append panics
// is kept in the deadletter table like any other the Record refuses.
func (s *Server) drainAuditAsync() {
	s.auditAsyncMu.RLock()
	ch := s.auditAsyncCh
	done := s.auditAsyncDone
	s.auditAsyncMu.RUnlock()
	defer close(done)
	linger := s.auditAsyncLinger
	batch := make([]*domain.AuditEvent, 0, auditAsyncBatchSize)
	for ev := range ch {
		batch = takeQueuedAuditEvents(append(batch[:0], ev), ch)
		batch = lingerForAuditEvents(batch, ch, linger)
		s.processAuditAsyncBatch(batch)
		s.releaseAuditWaiters(batch)
		clear(batch)
	}
}

// releaseAuditWaiters wakes the requests waiting for an event of the batch, each
// of which is now in the Record, in the deadletter table or logged as lost.
func (s *Server) releaseAuditWaiters(batch []*domain.AuditEvent) {
	for _, ev := range batch {
		waiter, ok := s.auditAsyncWaiters.LoadAndDelete(ev)
		if !ok {
			continue
		}
		if written, ok := waiter.(chan struct{}); ok {
			close(written)
		}
	}
}

// takeQueuedAuditEvents adds the events already waiting in ch to the batch, up to
// its capacity. It never waits: no event is held back to fill a batch.
func takeQueuedAuditEvents(batch []*domain.AuditEvent, ch <-chan *domain.AuditEvent) []*domain.AuditEvent {
	for len(batch) < cap(batch) {
		select {
		case ev, open := <-ch:
			if !open {
				return batch
			}
			batch = append(batch, ev)
		default:
			return batch
		}
	}
	return batch
}

// lingerForAuditEvents lets a batch that is still small grow: it waits up to
// linger for more events, and ends the wait when the batch reaches
// auditAsyncLingerBelow events or the channel closes, then takes what has queued
// meanwhile up to the batch's capacity. A zero linger waits for nothing. Events
// keep the order they were queued in, so the chain's order is the same.
func lingerForAuditEvents(batch []*domain.AuditEvent, ch <-chan *domain.AuditEvent, linger time.Duration) []*domain.AuditEvent {
	if linger <= 0 || len(batch) >= auditAsyncLingerBelow {
		return batch
	}
	timer := time.NewTimer(linger)
	defer timer.Stop()
	for len(batch) < auditAsyncLingerBelow {
		select {
		case ev, open := <-ch:
			if !open {
				return batch
			}
			batch = append(batch, ev)
		case <-timer.C:
			return batch
		}
	}
	return takeQueuedAuditEvents(batch, ch)
}

// processAuditAsyncBatch appends the events together. When that fails, each is
// written on its own, with its own retries and deadletter row, so an event the
// Record refuses takes no other with it.
func (s *Server) processAuditAsyncBatch(events []*domain.AuditEvent) {
	if len(events) > 1 && s.appendAuditBatch(events) {
		return
	}
	for _, ev := range events {
		s.processAuditAsyncEvent(ev)
	}
}

// appendAuditBatch appends the events in one transaction and reports whether it
// did. On false none of them were appended, unless an earlier try committed
// without saying so, which each event then finds out for itself.
func (s *Server) appendAuditBatch(events []*domain.AuditEvent) bool {
	ctx := s.drainContext()
	err := holdForAuditDatabase(ctx, len(events), func() error { return s.tryAuditAppend(ctx, events...) })
	if err != nil {
		slog.Warn("audit batch write failed, writing one event at a time",
			"events", len(events),
			fieldError, err)
		return false
	}
	s.countAuditEmitted(len(events), auditModeAsync)
	return true
}

func (s *Server) processAuditAsyncEvent(ev *domain.AuditEvent) {
	// Appends derive from the long-lived drain context so a shutdown
	// cancellation reaches a write in flight, which could otherwise outlast the
	// shutdown budget.
	s.commitAuditEvent(s.drainContext(), ev, auditModeAsync, s.committerSpillContext)
}

// commitAuditEvent writes one event on its own: to the Record with retries, and
// to the deadletter table when the Record does not take it. When the deadletter
// write meets an outage too, it starts over, so the event leaves memory only once
// one of the two holds it, both refused it, or parent ended. What parent's end
// leaves unwritten gets one last deadletter write, under lastSpillContext.
//
//nolint:contextcheck,nolintlint // the deadletter write outlives parent, which may be what failed the appends.
func (s *Server) commitAuditEvent(
	parent context.Context,
	ev *domain.AuditEvent,
	mode string,
	lastSpillContext func() (context.Context, context.CancelFunc),
) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("audit write panic recovered, event lost",
				"action", ev.Action,
				fieldResourceType, ev.ResourceType,
				"resource_id", ev.ResourceID,
				fieldProjectID, ev.ProjectID,
				"actor_id", ev.ActorID,
				"details", string(ev.Details),
				"panic", r,
				"stack", string(debug.Stack()))
			s.countAuditDropped("panic")
		}
	}()

	for round := 0; ; round++ {
		cause := s.appendAuditWithRetry(parent, ev, mode)
		if cause == nil {
			return
		}
		stopped := parent.Err() != nil
		spillContext := lastSpillContext
		if !stopped {
			spillContext = func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(parent, auditWriteTimeout)
			}
		}
		err := s.spillAuditEvent(spillContext, ev, cause)
		if err == nil {
			return
		}
		if stopped || !auditWriteUnanswered(err) {
			s.loseAuditEvent(ev, cause, err)
			return
		}
		// When parent ends here, the next round is the last.
		_ = waitAuditRetry(parent, round)
	}
}

// errAuditDrainStopped reports that a shutdown ended the retries of a write.
var errAuditDrainStopped = errors.New("audit drain stopped")

// auditDatabaseAway reports whether err says that the database takes no write
// from anyone: no connection to it, or a server that is starting, stopping,
// read-only or out of disk. A statement that ran out of time is not one, because
// a chain another writer holds looks the same.
func auditDatabaseAway(err error) bool {
	if err == nil {
		return false
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return true
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pgErr.Code {
		case "25006", // read_only_sql_transaction: a standby, or a demoted primary
			"53100": // disk_full
			return true
		}
	}
	err = store.ClassifyDBError(err)
	return errors.Is(err, store.ErrDBUnavailable) || errors.Is(err, store.ErrPoolTimeout)
}

// auditWriteUnanswered reports whether a write failed without the database
// refusing it: the database is away, or the write ran out of time or was canceled.
func auditWriteUnanswered(err error) bool {
	return auditDatabaseAway(err) || pgconn.Timeout(err) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

// waitAuditRetry waits before the next try after the given number of earlier
// waits, and reports false when ctx ended first.
func waitAuditRetry(ctx context.Context, waits int) bool {
	timer := time.NewTimer(auditRetryDelays[min(waits, len(auditRetryDelays)-1)])
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// holdForAuditDatabase runs write, and runs it again for as long as the database
// is away. It returns the first answer that is not an outage, or the last failure
// marked with errAuditDrainStopped once ctx ended.
func holdForAuditDatabase(ctx context.Context, events int, write func() error) error {
	start := time.Now()
	for waits := 0; ; waits++ {
		err := write()
		if !auditDatabaseAway(err) {
			if waits > 0 && ctx.Err() == nil {
				slog.Info("the database answers audit writes again", "events", events, "waited", time.Since(start))
			}
			return err
		}
		if waits == 0 {
			slog.Warn("the database is away, audit events wait in memory", "events", events, fieldError, err)
		}
		if !waitAuditRetry(ctx, waits) {
			return fmt.Errorf("%w: %w", errAuditDrainStopped, err)
		}
	}
}

// appendAuditWithRetry writes the event to the Record: one try and one more
// after each of auditRetryDelays. Tries that find the database away do not count.
// It returns the last failure, marked with errAuditDrainStopped when parent ended
// while it waited.
func (s *Server) appendAuditWithRetry(parent context.Context, ev *domain.AuditEvent, mode string) error {
	var lastErr error
	for attempt := range len(auditRetryDelays) + 1 {
		if attempt > 0 && !waitAuditRetry(parent, attempt-1) {
			return fmt.Errorf("%w: %w", errAuditDrainStopped, lastErr)
		}
		err := holdForAuditDatabase(parent, 1, func() error { return s.tryAuditAppend(parent, ev) })
		// The id was given at enqueue, so finding it in the Record means an
		// earlier try committed although it reported an error.
		if err == nil || errors.Is(err, record.ErrEntryExists) {
			s.countAuditRetry(attempt, fieldSuccess)
			s.countAuditEmitted(1, mode)
			return nil
		}
		if errors.Is(err, errAuditDrainStopped) {
			return err
		}
		lastErr = err
		s.countAuditRetry(attempt, wordFailed)
		slog.Warn("audit event write attempt failed",
			"action", ev.Action,
			fieldResourceType, ev.ResourceType,
			"resource_id", ev.ResourceID,
			"attempt", attempt+1,
			fieldError, err)
	}
	return lastErr
}

// tryAuditAppend appends the events once, together. A panic is the try's error, so
// an event goes on to the deadletter table instead of being lost with the stack.
func (s *Server) tryAuditAppend(parent context.Context, events ...*domain.AuditEvent) (err error) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("audit drainer panic recovered",
				"events", len(events),
				"panic", r,
				"stack", string(debug.Stack()))
			err = fmt.Errorf("audit append panic: %v", r)
		}
	}()
	ctx, cancel := context.WithTimeout(parent, auditWriteTimeout)
	defer cancel()
	return record.Append(ctx, s.auditStore(), events...)
}

// countAuditRetry counts the outcome of a retry; the first try is not one.
//
//nolint:contextcheck,nolintlint // the counters are recorded after the write's context has ended.
func (s *Server) countAuditRetry(attempt int, outcome string) {
	if attempt == 0 || s.metrics == nil || s.metrics.AuditRetryAttempts == nil {
		return
	}
	s.metrics.AuditRetryAttempts.Add(context.Background(), 1,
		metric.WithAttributes(
			attribute.Int("attempt", attempt),
			attribute.String("outcome", outcome)))
}

//nolint:contextcheck,nolintlint // the counters are recorded after the write's context has ended.
func (s *Server) countAuditEmitted(entries int, mode string) {
	if s.metrics == nil || s.metrics.AuditEventsEmitted == nil {
		return
	}
	s.metrics.AuditEventsEmitted.Add(context.Background(), int64(entries),
		metric.WithAttributes(attribute.String("mode", mode)))
}

// countAuditDropped counts one event that is stored nowhere. Nothing that was
// written, or is still waiting to be, counts.
//
//nolint:contextcheck,nolintlint // the counters are recorded after the write's context has ended.
func (s *Server) countAuditDropped(reason string) {
	if s.metrics == nil || s.metrics.AuditEventsDropped == nil {
		return
	}
	s.metrics.AuditEventsDropped.Add(context.Background(), 1,
		metric.WithAttributes(attribute.String(fieldReason, reason)))
}

// spillAuditEvent keeps an event the Record would not take in the deadletter
// table. A row that is already there is one an earlier try wrote without getting
// the answer.
//
//nolint:contextcheck,nolintlint // the counters are recorded after the write's context has ended.
func (s *Server) spillAuditEvent(
	spillContext func() (context.Context, context.CancelFunc),
	ev *domain.AuditEvent,
	cause error,
) error {
	ctx, cancel := spillContext()
	defer cancel()
	err := s.auditDeadletterStore().CreateAuditEventDeadletter(ctx, ev, cause.Error(), len(auditRetryDelays))
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.ConstraintName == "audit_events_deadletter_pkey" {
		err = nil
	}
	if err != nil {
		return err
	}
	slog.Warn("audit event spilled to deadletter table",
		"action", ev.Action,
		fieldResourceType, ev.ResourceType,
		"resource_id", ev.ResourceID,
		"retry_count", len(auditRetryDelays),
		"primary_error", cause.Error())
	if s.metrics != nil && s.metrics.AuditEventsDeadlettered != nil {
		s.metrics.AuditEventsDeadlettered.Add(context.Background(), 1,
			metric.WithAttributes(attribute.String(fieldReason, "write_failed")))
	}
	return nil
}

// loseAuditEvent logs the whole of an event that neither table took, and counts it.
func (s *Server) loseAuditEvent(ev *domain.AuditEvent, cause, deadletterErr error) {
	slog.Error("audit event deadletter write ALSO failed, event lost",
		"action", ev.Action,
		fieldResourceType, ev.ResourceType,
		"resource_id", ev.ResourceID,
		fieldProjectID, ev.ProjectID,
		"actor_id", ev.ActorID,
		"details", string(ev.Details),
		"primary_error", cause.Error(),
		"deadletter_error", deadletterErr)
	s.countAuditDropped("deadletter_failed")
}

// committerSpillContext bounds the last deadletter write of an event of the
// committer: after a shutdown canceled the drain, the events left share one
// deadline.
func (s *Server) committerSpillContext() (context.Context, context.CancelFunc) {
	s.auditAsyncMu.RLock()
	deadline := s.auditSpillDeadline
	s.auditAsyncMu.RUnlock()
	if deadline.IsZero() {
		return directSpillContext()
	}
	return context.WithDeadline(auditWriterContext(), deadline)
}

func directSpillContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(auditWriterContext(), auditWriteTimeout)
}

// drainContext returns the long-lived parent context for per-event drainer
// operations. Falls back to context.Background() when startAuditAsyncDrain
// has not been invoked (test paths that bypass NewServer).
func (s *Server) drainContext() context.Context {
	s.auditAsyncMu.RLock()
	ctx := s.drainCtx
	s.auditAsyncMu.RUnlock()
	if ctx == nil {
		return auditWriterContext()
	}
	return ctx
}

// auditWriterContext is what the Record writer starts from: no request, and the
// events of any project.
func auditWriterContext() context.Context {
	return store.PlatformContext(context.Background(), store.PlatformAudit)
}

// AuditDrainerQueueDepth returns the current number of buffered audit
// events pending drain. Satisfies telemetry.AuditDrainerStatsProvider so
// the observable gauge callback can report saturation without exposing
// channel internals to callers outside this package.
func (s *Server) AuditDrainerQueueDepth() int64 {
	s.auditAsyncMu.RLock()
	ch := s.auditAsyncCh
	s.auditAsyncMu.RUnlock()
	if ch == nil {
		return 0
	}
	return int64(len(ch))
}

// AuditDrainerQueueCapacity returns the buffer capacity of the async
// drainer channel (0 before startAuditAsyncDrain has been called).
func (s *Server) AuditDrainerQueueCapacity() int64 {
	s.auditAsyncMu.RLock()
	ch := s.auditAsyncCh
	s.auditAsyncMu.RUnlock()
	if ch == nil {
		return 0
	}
	return int64(cap(ch))
}

// stopAuditAsyncDrain shuts the committer down in three phases:
//  1. Stop admitting events. The queue closes once every request already
//     waiting for room has handed its event over; a later emit writes its own.
//  2. Wait up to auditAsyncShutdownTimeout for the committer to flush the
//     backlog, and for a database that is away to come back.
//  3. Cancel drainCtx, which aborts an append in flight. What is left goes to
//     the deadletter table within auditShutdownSpillTimeout, and what that does
//     not take is logged whole and counted as dropped.
//
// The cancel happens regardless of whether the wait timed out; without it a
// stalled DB call could otherwise outlast Server.Close.
func (s *Server) stopAuditAsyncDrain() {
	s.auditAsyncStopOnce.Do(func() {
		// An emitter reads the flag and registers as a sender under the read
		// lock, so once the flag is set under the write lock no sender is added
		// and the close below never races a send.
		s.auditAsyncMu.Lock()
		s.auditAsyncStopped = true
		ch := s.auditAsyncCh
		s.auditAsyncMu.Unlock()
		if ch == nil {
			return
		}
		s.auditAsyncCloser.Go(func() {
			s.auditAsyncSenders.Wait()
			close(ch)
		})
	})
	s.auditAsyncMu.RLock()
	done := s.auditAsyncDone
	s.auditAsyncMu.RUnlock()
	if done == nil {
		return
	}
	timedOut := false
	shutdownTimer := time.NewTimer(auditAsyncShutdownTimeout)
	select {
	case <-done:
		shutdownTimer.Stop()
	case <-shutdownTimer.C:
		timedOut = true
		slog.Warn("audit async drain did not finish within shutdown timeout",
			"timeout", auditAsyncShutdownTimeout)
	}
	s.auditAsyncMu.Lock()
	cancel := s.drainCancel
	if timedOut {
		s.auditSpillDeadline = time.Now().Add(auditShutdownSpillTimeout)
	}
	s.auditAsyncMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if timedOut {
		graceTimer := time.NewTimer(auditDrainCancelGrace)
		select {
		case <-done:
			graceTimer.Stop()
		case <-graceTimer.C:
			slog.Warn("audit drainer still alive after grace period, waiting for exit")
			<-done
		}
	}
	s.auditAsyncCloser.Wait()
	s.auditAsyncLoop.Wait()
}

// marshalAndCapDetails redacts secret-shaped values and marshals details.
// The Record stores at most store.RecordDataCapBytes and keeps the hash of the
// full data, so an oversize payload is passed on whole and only counted here.
// Redacting before the payload is queued keeps a leaked secret out of the dead
// letter table too.
func (s *Server) marshalAndCapDetails(ctx context.Context, action string, details map[string]any) (json.RawMessage, error) {
	if redacted, shapes := scanAndRedact(details); len(shapes) > 0 {
		if m, ok := redacted.(map[string]any); ok {
			details = m
		}
		details["_redacted"] = shapes //nolint:nilaway // shapes is non-empty only for a non-nil map
		if s.metrics != nil && s.metrics.AuditDetailsRedacted != nil {
			for _, shape := range shapes {
				s.metrics.AuditDetailsRedacted.Add(ctx, 1,
					metric.WithAttributes(attribute.String("shape", shape)))
			}
		}
		slog.Warn("audit event details had secret-shaped substrings redacted",
			"action", action,
			"shapes", shapes)
	}

	detailsJSON, err := json.Marshal(details)
	if err != nil {
		return nil, err
	}
	if len(detailsJSON) > store.RecordDataCapBytes {
		slog.Warn("audit event details exceeded size cap; the entry will be truncated",
			"action", action,
			"original_bytes", len(detailsJSON),
			"cap_bytes", store.RecordDataCapBytes)
		if s.metrics != nil && s.metrics.AuditEventsTruncated != nil {
			s.metrics.AuditEventsTruncated.Add(ctx, 1,
				metric.WithAttributes(attribute.String("action", action)))
		}
	}
	return detailsJSON, nil
}

// validateActorForEmit rejects events with no actor when the context
// asserts the caller is a user or api_key. A missing actor on a
// user/api_key request is almost always a middleware bug and ships
// unattributable events; for compliance, refuse them.
//
// An empty actor_type is treated as "internal / unknown" and is allowed
// through (internal-secret callers, schedulers, and background workers
// fall into this category and legitimately have no logical actor).
func (s *Server) validateActorForEmit(ctx context.Context, action string) (actorID, actorType string, ok bool) {
	actorID = actorFromContext(ctx)
	actorType, _ = ctx.Value(ctxActorTypeKey).(string)
	if actorID != "" {
		return actorID, actorType, true
	}
	// Empty actor is only acceptable when the caller is a trusted
	// internal path (empty type, "internal", "sse_token"). Explicit
	// "user" or "api_key" with empty actor ID is a middleware bug.
	switch actorType {
	case "", wordInternal, "sse_token":
		return actorID, actorType, true
	}
	slog.Error("audit emit rejected: missing actor on authenticated request",
		"action", action,
		"actor_type", actorType)
	if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
		s.metrics.AuditEventsDropped.Add(ctx, 1,
			metric.WithAttributes(attribute.String(fieldReason, "missing_actor")))
	}
	return "", "", false
}

func (s *Server) auditEventFromContext(
	ctx context.Context,
	actorID string,
	actorType string,
	action string,
	resourceType string,
	resourceID string,
	details json.RawMessage,
) *domain.AuditEvent {
	markRequestAudited(ctx)
	return &domain.AuditEvent{
		ProjectID:     projectIDFromContext(ctx),
		ActorID:       actorID,
		ActorType:     actorType,
		Action:        action,
		ResourceType:  resourceType,
		ResourceID:    resourceID,
		Details:       details,
		RemoteIP:      remoteIPFromContext(ctx),
		UserAgent:     userAgentFromContext(ctx),
		RequestID:     requestIDFromContext(ctx),
		TraceID:       traceIDFromContext(ctx),
		SchemaVersion: domain.AuditEventSchemaVersionCurrent,
	}
}

// submitAuditEvent hands ev to the committer. Once the queue is more than three
// quarters full the caller also waits for the event to be written, which slows
// emitters down and means an answer given under load has its entry stored. A full
// queue makes it wait for room, which in an outage comes when the database is
// back or the server shuts down. The caller must hold no transaction: the
// committer needs a connection, and the project's chain head, to go on. The waits
// ignore the request's cancellation, because the entry is about something that
// already happened.
//
//nolint:contextcheck,nolintlint // the entry outlives the request.
func (s *Server) submitAuditEvent(ev *domain.AuditEvent) {
	s.auditAsyncMu.RLock()
	ch := s.auditAsyncCh
	if s.auditAsyncStopped || ch == nil {
		s.auditAsyncMu.RUnlock()
		// The committer is gone, so the event is written here: an audit entry for
		// a change that already committed must not be lost to the shutdown.
		ctx, cancel := context.WithTimeout(auditWriterContext(), auditSyncWriteTimeout)
		defer cancel()
		s.commitAuditEvent(ctx, ev, auditModeDirect, directSpillContext)
		return
	}
	s.auditAsyncSenders.Add(1)
	s.auditAsyncMu.RUnlock()

	if len(ch) < cap(ch)*3/4 {
		select {
		case ch <- ev:
			s.auditAsyncSenders.Done()
			return
		default:
		}
	}
	if s.metrics != nil && s.metrics.AuditEventsBackpressure != nil {
		s.metrics.AuditEventsBackpressure.Add(context.Background(), 1)
	}
	// Read before the handoff: a successful append rewrites ev.
	id := ev.ID
	written := make(chan struct{})
	s.auditAsyncWaiters.Store(ev, written)
	ch <- ev
	s.auditAsyncSenders.Done()

	timer := time.NewTimer(auditBackpressureWait)
	defer timer.Stop()
	select {
	case <-written:
	case <-timer.C:
		slog.Warn("audit event still queued after the backpressure wait",
			"event_id", id, "wait", auditBackpressureWait)
	}
}

// auditSyncWriteTimeout bounds the Record appends a caller makes itself once the
// committer has stopped.
const auditSyncWriteTimeout = 5 * time.Second

// knownAuditAction reports whether action is registered. An unregistered one is
// a bug in the caller: it is logged, counted as a drop and written nowhere.
func (s *Server) knownAuditAction(ctx context.Context, action, resourceType, resourceID string) bool {
	if domain.IsKnownAuditAction(action) {
		return true
	}
	slog.Error("audit event with an unknown action rejected",
		"action", action, fieldResourceType, resourceType, "resource_id", resourceID)
	if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
		s.metrics.AuditEventsDropped.Add(ctx, 1,
			metric.WithAttributes(attribute.String(fieldReason, "unknown_action")))
	}
	return false
}

// emitAuditEventAsync builds an audit event from the request context and
// hands it to the group committer. The write never joins the request
// transaction, so it is the call for an entry about a refused request, which
// rolls that transaction back. Inside a request transaction the handoff waits for
// the transaction to end, committed or not. The response waits for the handoff,
// and for the write only under backpressure. Actor and project are snapshotted
// from ctx before returning so the committer does not observe a cancelled
// request context.
func (s *Server) emitAuditEventAsync(ctx context.Context, action, resourceType, resourceID string, details map[string]any) {
	ev := s.buildOrDropAuditEvent(ctx, action, resourceType, resourceID, details)
	if ev == nil {
		return
	}
	// Every later try writes this id, so a try that committed without saying so
	// cannot be written a second time.
	if ev.ID == "" {
		ev.ID = uuid.Must(uuid.NewV7()).String()
	}
	if afterRequestTx(ctx, func() { s.submitAuditEvent(ev) }) {
		return
	}
	s.submitAuditEvent(ev)
}
