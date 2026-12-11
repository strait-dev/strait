package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
)

// Alerting rules for this subsystem live in strait-dev/infra RUNBOOK.md
// §audit-emit-health. The in-code health probe that feeds those alerts
// is in internal/health/audit_probe.go.

// auditAsyncBufferSize is the capacity of the buffered audit-event channel.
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

// auditAsyncShutdownTimeout bounds how long Close() waits for the drainer
// to flush pending events before abandoning them. A variable so tests that
// run the budget out need not wait for it.
var auditAsyncShutdownTimeout = 5 * time.Second

// auditDrainCancelGrace is how long Close waits for a canceled drainer before it
// logs that the drainer is still running.
const auditDrainCancelGrace = 500 * time.Millisecond

// auditRetryDelays is the in-memory retry schedule for transient
// append failures. The total budget is ~1.25 seconds per event,
// which blocks the drainer long enough to absorb a brief DB blip without
// indefinitely stalling the channel. After all retries fail the event is
// spilled to the audit_events_deadletter table via the store.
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
// straggling write after the queued backlog has been processed — bounding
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
	go s.drainAuditAsync()
}

// drainAuditAsync runs in a dedicated goroutine. It appends what waits in
// auditAsyncCh in batches and exits once the channel is closed and fully drained.
//
// Every write runs inside a deferred recover so a panic over one event cannot
// kill the drainer and silently stop the audit log. Panics are logged with a
// stack trace and metered as dropped events.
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
		clear(batch)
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
// did. On false none of them were appended.
func (s *Server) appendAuditBatch(events []*domain.AuditEvent) (appended bool) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("audit drainer panic recovered",
				"events", len(events),
				"panic", r,
				"stack", string(debug.Stack()))
			appended = false
		}
	}()

	ctx, cancel := context.WithTimeout(s.drainContext(), 10*time.Second)
	defer cancel()
	if err := record.Append(ctx, s.store, events...); err != nil {
		slog.Warn("audit batch write failed, writing one event at a time",
			"events", len(events),
			fieldError, err)
		return false
	}
	if s.metrics != nil && s.metrics.AuditEventsEmitted != nil {
		s.metrics.AuditEventsEmitted.Add(context.Background(), int64(len(events)),
			metric.WithAttributes(attribute.String("mode", "async")))
	}
	return true
}

func (s *Server) processAuditAsyncEvent(ev *domain.AuditEvent) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("audit drainer panic recovered",
				"action", ev.Action,
				fieldResourceType, ev.ResourceType,
				"resource_id", ev.ResourceID,
				"panic", r,
				"stack", string(debug.Stack()))
			if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
				s.metrics.AuditEventsDropped.Add(context.Background(), 1,
					metric.WithAttributes(attribute.String(fieldReason, "panic")))
			}
		}
	}()

	// Per-event contexts derive from the long-lived drain context so a shutdown
	// cancellation propagates into any in-flight DB call. Without this the 10s
	// per-event timeout could outlast the 5s shutdown budget and force
	// stopAuditAsyncDrain to abandon work that is still pending in the DB.
	parent := s.drainContext()
	if err := s.appendAuditWithRetry(parent, ev); err != nil && !errors.Is(err, errAuditDrainStopped) {
		s.spillAuditEvent(parent, ev, err)
	}
}

// errAuditDrainStopped reports that a shutdown ended the retries of a write.
var errAuditDrainStopped = errors.New("audit drain stopped")

// appendAuditWithRetry writes the event to the Record: one try and one more
// after each of auditRetryDelays. It returns the last failure, or
// errAuditDrainStopped when parent ended while it waited.
func (s *Server) appendAuditWithRetry(parent context.Context, ev *domain.AuditEvent) error {
	var lastErr error
	for attempt := range len(auditRetryDelays) + 1 {
		if attempt > 0 {
			t := time.NewTimer(auditRetryDelays[attempt-1])
			select {
			case <-parent.Done():
				t.Stop()
				return errAuditDrainStopped
			case <-t.C:
			}
		}
		ctx, cancel := context.WithTimeout(parent, 10*time.Second)
		err := record.Append(ctx, s.store, ev)
		cancel()
		// The id was given at enqueue, so finding it in the Record means an
		// earlier try committed although it reported an error.
		if err == nil || errors.Is(err, record.ErrEntryExists) {
			s.countAuditRetry(attempt, fieldSuccess)
			s.countAuditEmitted()
			return nil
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
func (s *Server) countAuditEmitted() {
	if s.metrics == nil || s.metrics.AuditEventsEmitted == nil {
		return
	}
	s.metrics.AuditEventsEmitted.Add(context.Background(), 1,
		metric.WithAttributes(attribute.String("mode", "async")))
}

// spillAuditEvent keeps an event the Record would not take in the deadletter
// table. When that fails too, the log holds the whole event.
//
//nolint:contextcheck,nolintlint // the counters are recorded after the write's context has ended.
func (s *Server) spillAuditEvent(parent context.Context, ev *domain.AuditEvent, cause error) {
	// The insert also derives from the drain's parent context so a shutdown
	// cancellation reaches it after the primary chain insert is abandoned.
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	if dlqErr := s.store.CreateAuditEventDeadletter(ctx, ev, cause.Error(), len(auditRetryDelays)); dlqErr != nil {
		slog.Error("audit event deadletter write ALSO failed — event lost",
			"action", ev.Action,
			fieldResourceType, ev.ResourceType,
			"resource_id", ev.ResourceID,
			fieldProjectID, ev.ProjectID,
			"actor_id", ev.ActorID,
			"details", string(ev.Details),
			"primary_error", cause.Error(),
			"deadletter_error", dlqErr)
		if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
			s.metrics.AuditEventsDropped.Add(context.Background(), 1,
				metric.WithAttributes(attribute.String(fieldReason, "deadletter_failed")))
		}
		return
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
}

// auditAsyncStarted reports whether startAuditAsyncDrain has run.
func (s *Server) auditAsyncStarted() bool {
	s.auditAsyncMu.RLock()
	defer s.auditAsyncMu.RUnlock()
	return s.auditAsyncCh != nil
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

// stopAuditAsyncDrain shuts the async drainer down in three phases:
//  1. Close the input channel so no new events can be enqueued and the
//     drainer goroutine sees the close after consuming what is already
//     buffered.
//  2. Wait up to auditAsyncShutdownTimeout for the drainer to finish
//     processing the queued backlog.
//  3. Cancel drainCtx — this aborts any in-flight DB call (including the
//     10s per-event timeout). The drainer goroutine sees the cancelled
//     parent context, returns, and closes auditAsyncDone.
//
// The cancel happens regardless of whether the wait timed out; without it a
// stalled DB call could otherwise outlast Server.Close by up to 10s.
func (s *Server) stopAuditAsyncDrain() {
	s.auditAsyncStopOnce.Do(func() {
		// Senders hold the read lock from reading the flag to the end of their
		// send, so the close below never races a send, and an emit that comes
		// after it sees the flag.
		s.auditAsyncMu.Lock()
		s.auditAsyncStopped = true
		if s.auditAsyncCh != nil {
			close(s.auditAsyncCh)
		}
		s.auditAsyncMu.Unlock()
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
	s.auditAsyncMu.RLock()
	cancel := s.drainCancel
	s.auditAsyncMu.RUnlock()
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
// unattributable events — for compliance, refuse them.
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

// enqueueAuditEventAsync hands ev to the drainer. The read lock is held from
// reading the stop flag to the end of the non-blocking send, which is what keeps
// stopAuditAsyncDrain from closing the channel under a send. Once the drainer
// has stopped, or while it is saturated, the event is written on the caller's
// goroutine.
func (s *Server) enqueueAuditEventAsync(ctx context.Context, ev *domain.AuditEvent) {
	// Every later try writes this id, so a try that committed without saying so
	// cannot be written a second time.
	if ev.ID == "" {
		ev.ID = uuid.Must(uuid.NewV7()).String()
	}

	s.auditAsyncMu.RLock()
	ch := s.auditAsyncCh
	if s.auditAsyncStopped || ch == nil {
		s.auditAsyncMu.RUnlock()
		// The drainer is gone, so the event is written here: an audit entry for a
		// change that already committed must not be lost to the shutdown.
		s.appendAuditSync(ctx, ev, "stopped")
		return
	}
	if len(ch) > cap(ch)*3/4 {
		s.auditAsyncMu.RUnlock()
		if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
			s.metrics.AuditEventsDropped.Add(ctx, 1,
				metric.WithAttributes(attribute.String(fieldReason, "backpressure_degraded")))
		}
		s.appendAuditSync(ctx, ev, "backpressure_degraded")
		return
	}
	select {
	case ch <- ev:
		s.auditAsyncMu.RUnlock()
	default:
		s.auditAsyncMu.RUnlock()
		if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
			s.metrics.AuditEventsDropped.Add(ctx, 1,
				metric.WithAttributes(attribute.String(fieldReason, "buffer_full")))
		}
		slog.Warn("audit async buffer full, dropping event",
			"action", ev.Action,
			fieldResourceType, ev.ResourceType,
			"resource_id", ev.ResourceID)
	}
}

// auditSyncWriteTimeout bounds a write made on the caller's goroutine.
const auditSyncWriteTimeout = 5 * time.Second

// appendAuditSync appends ev on the caller's goroutine. The write starts from
// a fresh context, not the request's: the request's carries its transaction,
// which may be over, and its cancellation, which must not lose the entry.
// reason names why the drainer was not used.
//
//nolint:contextcheck // the entry outlives the request, its cancellation and its transaction.
func (s *Server) appendAuditSync(ctx context.Context, ev *domain.AuditEvent, reason string) {
	syncCtx, syncCancel := context.WithTimeout(auditWriterContext(), auditSyncWriteTimeout)
	syncErr := record.Append(syncCtx, s.store, ev)
	syncCancel()
	outcome := fieldSuccess
	if syncErr != nil {
		outcome = fieldFailure
		slog.Warn("sync audit write failed", fieldReason, reason, "action", ev.Action, fieldError, syncErr)
		if reason != "backpressure_degraded" && s.metrics != nil && s.metrics.AuditEventsDropped != nil {
			s.metrics.AuditEventsDropped.Add(ctx, 1,
				metric.WithAttributes(attribute.String(fieldReason, reason)))
		}
	} else if s.metrics != nil && s.metrics.AuditEventsEmitted != nil {
		s.metrics.AuditEventsEmitted.Add(ctx, 1,
			metric.WithAttributes(attribute.String("mode", "sync_fallback")))
	}
	if s.metrics != nil && s.metrics.AuditEventsSyncFallback != nil {
		s.metrics.AuditEventsSyncFallback.Add(ctx, 1,
			metric.WithAttributes(attribute.String("outcome", outcome)))
	}
}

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
// hands it off to the background drainer. The write never joins the request
// transaction, so it is the call for an entry about a refused request, which
// rolls that transaction back. Safe to call on hot paths: the
// caller never blocks on the DB. If the buffer is full the event is dropped
// and a metric is incremented. Actor and project are snapshotted from ctx
// synchronously before returning so the detached worker does not observe a
// cancelled request context.
func (s *Server) emitAuditEventAsync(ctx context.Context, action, resourceType, resourceID string, details map[string]any) {
	ev := s.buildOrDropAuditEvent(ctx, action, resourceType, resourceID, details)
	if ev == nil {
		return
	}
	if !s.auditAsyncStarted() {
		// Async drain not started (e.g. in tests that bypass NewServer). The
		// event is written on the caller's goroutine, but on a context of its
		// own: an entry for a refused request must outlive the request
		// transaction that the refusal rolls back.
		s.appendAuditSync(ctx, ev, "drain_not_started")
		return
	}
	s.enqueueAuditEventAsync(ctx, ev)
}
