package scheduler

import (
	"context"
	"time"

	"strait/internal/deadletter"
	"strait/internal/domain"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// defaultAuditDLQReclaimBatch bounds a single reclaimer tick when no
// explicit batch is configured via WithAuditDLQReclaimBatch.
const defaultAuditDLQReclaimBatch = 200

// auditDLQPerEventReclaimTimeout bounds a single reclaim attempt so a
// wedged AppendAuditEvents (pgx connection hang, contended advisory
// lock, etc.) cannot stall the entire tick. The deadline is derived
// from the tick context so a shutdown cancellation still propagates
// through each per-event child context.
var auditDLQPerEventReclaimTimeout = 10 * time.Second

// auditDLQRetentionTimeout bounds the retention delete of one reaper pass. The delete locks the
// rows it drops in id order and waits for a row another writer holds, so a holder that stalls
// would otherwise hold the whole maintenance cycle. The rows stay for the next pass.
var auditDLQRetentionTimeout = time.Minute

// RecordRetention trims the oldest Record entries past each project's
// retention and returns how many it removed.
type RecordRetention interface {
	Run(ctx context.Context) (int64, error)
}

// WithRecordRetention enables Record retention. Nil leaves it off.
func (r *Reaper) WithRecordRetention(retention RecordRetention) *Reaper {
	r.recordRetention = retention
	return r
}

// WithAuditDLQReclaimBatch sets the maximum number of deadletter events
// the reclaimer processes per tick. Values <= 0 are ignored so the default
// remains in effect.
func (r *Reaper) WithAuditDLQReclaimBatch(n int) *Reaper {
	if n > 0 {
		r.auditDLQReclaimBatch = n
	}
	return r
}

// WithAuditDLQMaxAgeDays enables the DLQ retention reaper. Rows older than
// the configured window (by original event created_at) are dropped each
// tick and surfaced via audit.deadletter_aged events. A value of 0 keeps
// the sweep disabled — the legacy behavior.
func (r *Reaper) WithAuditDLQMaxAgeDays(days int) *Reaper {
	if days > 0 {
		r.auditDLQMaxAgeDays = days
	}
	return r
}

// WithAuditDLQMaxReclaimAttempts caps how many times the reclaimer will
// retry a single DLQ row's chain insert. After this many failures the row
// is skipped (it stays in the DLQ for operator triage) and the
// AuditReclaimerAbandoned counter is incremented. Pass 0 to disable the
// cap entirely (legacy behavior — every row is retried forever).
func (r *Reaper) WithAuditDLQMaxReclaimAttempts(n int) *Reaper {
	if n >= 0 {
		r.auditDLQMaxReclaimAttempts = n
	}
	return r
}

// reapAuditEvents runs Record retention.
func (r *Reaper) reapAuditEvents(ctx context.Context) {
	if r.recordRetention == nil {
		return
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "reaper.reapAuditEvents")
	defer span.End()

	// A failed chain does not undo the others, so count what was removed first.
	deleted, err := r.recordRetention.Run(ctx)
	if deleted > 0 {
		r.recordDeleted(ctx, "audit_events", deleted)
		r.recordAuditRetentionDeleted(ctx, deleted)
	}
	if err != nil {
		r.logger.Error("failed to reap audit events", "error", err)
		r.recordOperation(ctx, "audit_retention", "error")
		return
	}
	r.recordOperation(ctx, "audit_retention", "ok")
}

// recordAuditRetentionDeleted increments the retention deletion counter.
func (r *Reaper) recordAuditRetentionDeleted(ctx context.Context, n int64) {
	if r.metrics == nil || n <= 0 {
		return
	}
	r.metrics.AuditRetentionDeleted.Add(ctx, n, metric.WithAttributes())
}

// recordReclaimerSuccess increments the reclaimer success counter.
func (r *Reaper) recordReclaimerSuccess(ctx context.Context, n int) {
	if r.metrics == nil || n <= 0 {
		return
	}
	r.metrics.AuditReclaimerSuccess.Add(ctx, int64(n))
}

// recordReclaimerFailed increments the reclaimer failure counter with a reason label.
func (r *Reaper) recordReclaimerFailed(ctx context.Context, n int, reason string) {
	if r.metrics == nil || n <= 0 {
		return
	}
	r.metrics.AuditReclaimerFailed.Add(ctx, int64(n), metric.WithAttributes(
		attribute.String("reason", reason),
	))
}

// recordReclaimerAbandoned increments the abandoned counter when a DLQ row
// hits the max-attempts cap and is skipped this tick. It stays in the DLQ
// so an operator can manually inspect or drop it.
func (r *Reaper) recordReclaimerAbandoned(ctx context.Context, n int) {
	if r.metrics == nil || n <= 0 {
		return
	}
	r.metrics.AuditReclaimerAbandoned.Add(ctx, int64(n))
}

// recordDeadletterAged increments the DLQ retention drop counter, labeled
// by project_id so a single noisy project does not hide drops elsewhere.
func (r *Reaper) recordDeadletterAged(ctx context.Context, projectID string, n int64) {
	if r.metrics == nil || n <= 0 {
		return
	}
	r.metrics.AuditDeadletterAged.Add(ctx, n, metric.WithAttributes())
}

// reapDeadletter drops audit_events_deadletter rows older than the
// configured AUDIT_DLQ_MAX_AGE_DAYS window. Disabled when the value is 0.
//
// For every project that lost rows, the store emits an audit.deadletter_aged
// event into the chain in the same transaction as the deletion. If the marker
// cannot be written, the rows remain for a later retry.
func (r *Reaper) reapDeadletter(ctx context.Context) {
	ctx, span := otel.Tracer("strait").Start(ctx, "reaper.reapDeadletter")
	defer span.End()

	if r.auditDLQMaxAgeDays <= 0 {
		return
	}
	now, ok := r.retentionNow(ctx, "audit_dlq_retention")
	if !ok {
		return
	}
	cutoff, ok := auditRetentionCutoff(now.UTC(), r.auditDLQMaxAgeDays)
	if !ok {
		r.logger.Error("invalid audit deadletter max age days",
			"days", r.auditDLQMaxAgeDays, "max_days", domain.MaxAuditRetentionDays)
		r.recordOperation(ctx, "audit_dlq_retention", "error")
		return
	}
	retentionStore, ok := r.store.(interface {
		DeleteAuditDeadletterOlderThanWithAudit(ctx context.Context, cutoff time.Time, maxAgeDays int) (map[string]int64, error)
	})
	if !ok {
		r.logger.Error("audit deadletter retention requires atomic audit-delete store support")
		r.recordOperation(ctx, "audit_dlq_retention", "error")
		return
	}
	deleteCtx, cancel := context.WithTimeout(ctx, auditDLQRetentionTimeout)
	defer cancel()
	dropped, err := retentionStore.DeleteAuditDeadletterOlderThanWithAudit(deleteCtx, cutoff, r.auditDLQMaxAgeDays)
	if err != nil {
		r.logger.Error("failed to drop aged audit deadletter rows", "error", err)
		r.recordOperation(ctx, "audit_dlq_retention", "error")
		return
	}

	for projectID, n := range dropped {
		if n <= 0 {
			continue
		}
		r.logger.Info("aged out audit deadletter rows",
			"project_id", projectID, "dropped", n,
			"max_age_days", r.auditDLQMaxAgeDays, "cutoff", cutoff)
		r.recordDeadletterAged(ctx, projectID, n)
	}
	r.recordOperation(ctx, "audit_dlq_retention", "ok")
}

func auditRetentionCutoff(now time.Time, days int) (time.Time, bool) {
	if days <= 0 || days > domain.MaxAuditRetentionDays {
		return time.Time{}, false
	}
	return now.AddDate(0, 0, -days), true
}

// reclaimAuditDeadletter replays deadlettered audit events back into the
// Record. The batch is bounded by auditDLQReclaimBatch
// so a large backlog is drained across multiple ticks. Three policy gates
// shape the per-row decision:
//
//  1. Idempotency: if reclaimed_event_id is already set, the chain insert
//     was previously successful and only the DLQ delete is missing —
//     skip the chain insert and just delete.
//  2. Max-attempts: if attempt_count >= auditDLQMaxReclaimAttempts (and
//     the cap is enabled), the row is permanently broken; skip it this
//     tick and bump the abandoned counter.
//  3. Successful insert: assign a fresh chain ID, write to chain, mark
//     reclaimed_event_id on the DLQ row (so a retry skips re-insert),
//     then delete the DLQ row.
//
// On insert failure the attempt_count is incremented so subsequent ticks
// converge on the abandoned state instead of looping forever.
func (r *Reaper) reclaimAuditDeadletter(ctx context.Context) {
	ctx, span := otel.Tracer("strait").Start(ctx, "reaper.reclaimAuditDeadletter")
	defer span.End()

	batch := r.auditDLQReclaimBatch
	if batch <= 0 {
		batch = defaultAuditDLQReclaimBatch
	}
	span.SetAttributes(attribute.Int("reclaim.batch_size", batch))

	events, ids, attempts, err := r.store.ListAuditEventsDeadletterWithAttempts(ctx, batch)
	if err != nil {
		r.logger.Error("failed to list audit deadletter", "error", err)
		r.recordOperation(ctx, "audit_dlq_reclaim", "error")
		r.recordReclaimerFailed(ctx, 1, "list_error")
		return
	}
	if len(events) == 0 {
		span.SetAttributes(
			attribute.Int("reclaim.succeeded", 0),
			attribute.Int("reclaim.failed", 0),
		)
		return
	}

	reclaimed := 0
	insertFailed := 0
	deleteFailed := 0
	abandoned := 0
	for i, ev := range events {
		dlqID := ids[i]
		info := attempts[i]

		// (1) Idempotent retry path: chain insert previously succeeded,
		// only the DLQ cleanup remains.
		if info.ReclaimedEventID != nil && *info.ReclaimedEventID != "" {
			if delErr := r.store.DeleteAuditEventDeadletter(ctx, dlqID, ev.ProjectID); delErr != nil {
				r.logger.Error("audit deadletter delete failed for previously-reclaimed row",
					"deadletter_id", dlqID, "new_event_id", *info.ReclaimedEventID, "error", delErr)
				deleteFailed++
				continue
			}
			reclaimed++
			continue
		}

		// (2) Max-attempts gate: skip the row this tick.
		if deadletter.ReclaimAbandoned(info.AttemptCount, r.auditDLQMaxReclaimAttempts) {
			r.logger.Warn("audit deadletter row hit max reclaim attempts; skipping",
				"deadletter_id", dlqID, "attempt_count", info.AttemptCount,
				"max", r.auditDLQMaxReclaimAttempts, "action", ev.Action)
			abandoned++
			continue
		}

		// (3) Fresh attempt: atomically lock the DLQ row, insert into the
		// signed chain, mark it reclaimed, and delete the DLQ row in one
		// transaction. The store method is the single replay primitive used
		// by both admin and scheduler paths.
		newEventID := uuid.Must(uuid.NewV7()).String()
		insertCtx, insertCancel := context.WithTimeout(ctx, auditDLQPerEventReclaimTimeout)
		_, replayed, writeErr := r.store.ReplayAuditEventDeadletter(insertCtx, dlqID, ev.ProjectID, newEventID)
		insertCancel()
		if writeErr != nil {
			r.logger.Warn("audit deadletter replay failed",
				"deadletter_id", dlqID, "action", ev.Action, "error", writeErr)
			insertFailed++
			if incErr := r.store.IncrementAuditDeadletterAttempt(ctx, dlqID); incErr != nil {
				r.logger.Error("failed to increment dlq attempt count",
					"deadletter_id", dlqID, "error", incErr)
			}
			continue
		}
		if !replayed {
			continue
		}
		reclaimed++
	}

	span.SetAttributes(
		attribute.Int("reclaim.succeeded", reclaimed),
		attribute.Int("reclaim.failed", insertFailed+deleteFailed),
		attribute.Int("reclaim.abandoned", abandoned),
	)

	if reclaimed > 0 {
		r.logger.Info("reclaimed audit deadletter events",
			"reclaimed", reclaimed, "total", len(events))
		r.recordDeleted(ctx, "audit_deadletter_reclaimed", int64(reclaimed))
		r.recordReclaimerSuccess(ctx, reclaimed)
	}
	if insertFailed > 0 {
		r.recordReclaimerFailed(ctx, insertFailed, "chain_insert_failed")
	}
	if deleteFailed > 0 {
		r.recordReclaimerFailed(ctx, deleteFailed, "dlq_delete_failed")
	}
	if abandoned > 0 {
		r.recordReclaimerAbandoned(ctx, abandoned)
	}
	r.recordOperation(ctx, "audit_dlq_reclaim", "ok")
}
