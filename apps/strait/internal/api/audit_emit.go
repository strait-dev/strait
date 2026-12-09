package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"runtime/debug"
	"time"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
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
// to flush pending events before abandoning them.
const auditAsyncShutdownTimeout = 5 * time.Second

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
			"error", err)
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
				"resource_type", ev.ResourceType,
				"resource_id", ev.ResourceID,
				"panic", r,
				"stack", string(debug.Stack()))
			if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
				s.metrics.AuditEventsDropped.Add(context.Background(), 1,
					metric.WithAttributes(attribute.String("reason", "panic")))
			}
		}
	}()

	// Retry loop: N+1 attempts total (one initial + len(auditRetryDelays)
	// retries). Between attempts, sleep by the configured backoff. If all
	// attempts fail, spill to the deadletter table; if THAT also fails,
	// log the full event as a last-resort forensic record.
	//
	// Per-event ctx is derived from the long-lived s.drainCtx so a shutdown
	// cancellation propagates into any in-flight DB call. Without this the
	// 10s per-event timeout could outlast the 5s shutdown budget and force
	// stopAuditAsyncDrain to abandon work that is still pending in the DB.
	parent := s.drainContext()
	var lastErr error
	attempts := len(auditRetryDelays) + 1
	for attempt := range attempts {
		if attempt > 0 {
			t := time.NewTimer(auditRetryDelays[attempt-1])
			select {
			case <-parent.Done():
				t.Stop()
				return
			case <-t.C:
			}
		}
		ctx, cancel := context.WithTimeout(parent, 10*time.Second)
		err := record.Append(ctx, s.store, ev)
		cancel()
		// The id was given at enqueue, so finding it in the Record means an
		// earlier try committed although it reported an error.
		if err == nil || errors.Is(err, record.ErrEntryExists) {
			if attempt > 0 && s.metrics != nil && s.metrics.AuditRetryAttempts != nil {
				s.metrics.AuditRetryAttempts.Add(context.Background(), 1,
					metric.WithAttributes(
						attribute.Int("attempt", attempt),
						attribute.String("outcome", "success")))
			}
			if s.metrics != nil && s.metrics.AuditEventsEmitted != nil {
				s.metrics.AuditEventsEmitted.Add(context.Background(), 1,
					metric.WithAttributes(attribute.String("mode", "async")))
			}
			return
		}
		lastErr = err
		if attempt > 0 && s.metrics != nil && s.metrics.AuditRetryAttempts != nil {
			s.metrics.AuditRetryAttempts.Add(context.Background(), 1,
				metric.WithAttributes(
					attribute.Int("attempt", attempt),
					attribute.String("outcome", "failed")))
		}
		slog.Warn("audit event write attempt failed",
			"action", ev.Action,
			"resource_type", ev.ResourceType,
			"resource_id", ev.ResourceID,
			"attempt", attempt+1,
			"error", err)
	}

	// All retries exhausted — spill to deadletter. The DLQ insert also
	// derives from the drain's parent context so a shutdown cancellation
	// reaches it even after the primary chain insert is abandoned.
	dlqCtx, dlqCancel := context.WithTimeout(parent, 10*time.Second)
	defer dlqCancel()
	lastErrStr := ""
	if lastErr != nil {
		lastErrStr = lastErr.Error()
	}
	if dlqErr := s.store.CreateAuditEventDeadletter(dlqCtx, ev, lastErrStr, len(auditRetryDelays)); dlqErr != nil {
		slog.Error("audit event deadletter write ALSO failed — event lost",
			"action", ev.Action,
			"resource_type", ev.ResourceType,
			"resource_id", ev.ResourceID,
			"project_id", ev.ProjectID,
			"actor_id", ev.ActorID,
			"details", string(ev.Details),
			"primary_error", lastErrStr,
			"deadletter_error", dlqErr)
		if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
			s.metrics.AuditEventsDropped.Add(context.Background(), 1,
				metric.WithAttributes(attribute.String("reason", "deadletter_failed")))
		}
		return
	}
	slog.Warn("audit event spilled to deadletter table",
		"action", ev.Action,
		"resource_type", ev.ResourceType,
		"resource_id", ev.ResourceID,
		"retry_count", len(auditRetryDelays),
		"primary_error", lastErrStr)
	if s.metrics != nil && s.metrics.AuditEventsDeadlettered != nil {
		s.metrics.AuditEventsDeadlettered.Add(context.Background(), 1,
			metric.WithAttributes(attribute.String("reason", "write_failed")))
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
		graceTimer := time.NewTimer(500 * time.Millisecond)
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
		details["_redacted"] = shapes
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
	case "", "internal", "sse_token":
		return actorID, actorType, true
	}
	slog.Error("audit emit rejected: missing actor on authenticated request",
		"action", action,
		"actor_type", actorType)
	if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
		s.metrics.AuditEventsDropped.Add(ctx, 1,
			metric.WithAttributes(attribute.String("reason", "missing_actor")))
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
				metric.WithAttributes(attribute.String("reason", "backpressure_degraded")))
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
				metric.WithAttributes(attribute.String("reason", "buffer_full")))
		}
		slog.Warn("audit async buffer full, dropping event",
			"action", ev.Action,
			"resource_type", ev.ResourceType,
			"resource_id", ev.ResourceID)
	}
}

// auditSyncWriteTimeout bounds a write made on the caller's goroutine.
const auditSyncWriteTimeout = 5 * time.Second

// appendAuditSync appends ev on the caller's goroutine. The write starts from
// a fresh context, not the request's: the request's carries its transaction,
// which may be over, and its cancellation, which must not lose the entry.
// reason names why the drainer was not used.
func (s *Server) appendAuditSync(ctx context.Context, ev *domain.AuditEvent, reason string) {
	syncCtx, syncCancel := context.WithTimeout(auditWriterContext(), auditSyncWriteTimeout)
	syncErr := record.Append(syncCtx, s.store, ev)
	syncCancel()
	outcome := "success"
	if syncErr != nil {
		outcome = "failure"
		slog.Warn("sync audit write failed", "reason", reason, "action", ev.Action, "error", syncErr)
		if reason != "backpressure_degraded" && s.metrics != nil && s.metrics.AuditEventsDropped != nil {
			s.metrics.AuditEventsDropped.Add(ctx, 1,
				metric.WithAttributes(attribute.String("reason", reason)))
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

// emitAuditEventRawAsync is a narrow fast path for callers that can prove
// their details JSON is already valid, bounded, and free of user-supplied
// secret-bearing values. Generic handlers must use emitAuditEventAsync so
// marshalAndCapDetails can run redaction and size enforcement.
func (s *Server) emitAuditEventRawAsync(
	ctx context.Context,
	action string,
	resourceType string,
	resourceID string,
	detailsJSON json.RawMessage,
) bool {
	if len(detailsJSON) > store.RecordDataCapBytes {
		return false
	}
	if !domain.IsKnownAuditAction(action) {
		slog.Error("emitAuditEventRawAsync: unknown action rejected",
			"action", action, "resource_type", resourceType, "resource_id", resourceID)
		if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
			s.metrics.AuditEventsDropped.Add(ctx, 1,
				metric.WithAttributes(attribute.String("reason", "unknown_action")))
		}
		return true
	}
	if !s.auditAsyncStarted() {
		return false
	}
	actorID, actorType, ok := s.validateActorForEmit(ctx, action)
	if !ok {
		return true
	}
	ev := s.auditEventFromContext(ctx, actorID, actorType, action, resourceType, resourceID, detailsJSON)
	s.enqueueAuditEventAsync(ctx, ev)
	return true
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
	if !domain.IsKnownAuditAction(action) {
		slog.Error("emitAuditEventAsync: unknown action rejected",
			"action", action, "resource_type", resourceType, "resource_id", resourceID)
		if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
			s.metrics.AuditEventsDropped.Add(ctx, 1,
				metric.WithAttributes(attribute.String("reason", "unknown_action")))
		}
		return
	}
	if !s.auditAsyncStarted() {
		// Async drain not started (e.g. in tests that bypass NewServer). The
		// event is written on the caller's goroutine, but on a context of its
		// own: an entry for a refused request must outlive the request
		// transaction that the refusal rolls back.
		ev, err := s.buildAuditEvent(ctx, action, resourceType, resourceID, details)
		if err != nil {
			if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
				s.metrics.AuditEventsDropped.Add(ctx, 1,
					metric.WithAttributes(attribute.String("reason", "details_marshal_failed")))
			}
			return
		}
		if ev == nil {
			return
		}
		s.appendAuditSync(ctx, ev, "drain_not_started")
		return
	}
	actorID, actorType, ok := s.validateActorForEmit(ctx, action)
	if !ok {
		return
	}
	detailsJSON, err := s.marshalAndCapDetails(ctx, action, details)
	if err != nil {
		slog.Warn("failed to marshal async audit event details",
			"action", action, "error", err)
		return
	}
	ev := s.auditEventFromContext(ctx, actorID, actorType, action, resourceType, resourceID, detailsJSON)
	s.enqueueAuditEventAsync(ctx, ev)
}
