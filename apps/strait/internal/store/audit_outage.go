package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
)

// What a writer of audit events does while the database is away. The API's committer
// (internal/rest/audit_emit.go) and the worker plane's (internal/workers/audit_group.go) both keep
// their events in memory, in order, and write them once the database is back.

// AuditRetryDelays is the wait before each further try of an audit write. While the database is away
// the last one repeats.
var AuditRetryDelays = []time.Duration{
	50 * time.Millisecond,
	200 * time.Millisecond,
	1 * time.Second,
}

// ErrAuditDrainStopped reports that a shutdown ended the retries of an audit write.
var ErrAuditDrainStopped = errors.New("audit drain stopped")

// AuditDatabaseAway reports whether err says that the database takes no write
// from anyone: no connection to it, or a server that is starting, stopping,
// read-only or out of disk. A statement that ran out of time is not one, because
// a chain another writer holds looks the same.
func AuditDatabaseAway(err error) bool {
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
	err = ClassifyDBError(err)
	return errors.Is(err, ErrDBUnavailable) || errors.Is(err, ErrPoolTimeout)
}

// AuditWriteUnanswered reports whether a write failed without the database
// refusing it: the database is away, or the write ran out of time or was canceled. The server's own
// timeouts count too: the lock timeout ends the wait for a chain that another writer holds.
func AuditWriteUnanswered(err error) bool {
	if AuditDatabaseAway(err) || pgconn.Timeout(err) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	err = ClassifyDBError(err)
	return errors.Is(err, ErrLockTimeout) || errors.Is(err, ErrStatementTimeout)
}

// WaitAuditRetry waits before the next try after the given number of earlier
// waits, and reports false when ctx ended first.
func WaitAuditRetry(ctx context.Context, delays []time.Duration, waits int) bool {
	timer := time.NewTimer(delays[min(waits, len(delays)-1)])
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// HoldForAuditDatabase runs write, and runs it again for as long as the database
// is away. It returns the first answer that is not an outage, or the last failure
// marked with ErrAuditDrainStopped once ctx ended.
func HoldForAuditDatabase(ctx context.Context, delays []time.Duration, events int, write func() error) error {
	start := time.Now()
	for waits := 0; ; waits++ {
		err := write()
		if !AuditDatabaseAway(err) {
			if waits > 0 && ctx.Err() == nil {
				slog.InfoContext(ctx, "the database answers audit writes again", "events", events, "waited", time.Since(start))
			}
			return err
		}
		if waits == 0 {
			slog.WarnContext(ctx, "the database is away, audit events wait in memory", "events", events, "error", err)
		}
		if !WaitAuditRetry(ctx, delays, waits) {
			return fmt.Errorf("%w: %w", ErrAuditDrainStopped, err)
		}
	}
}

// LoseAuditEvent logs the whole of an event that is stored nowhere, and counts it in lost, which is nil
// without metrics. deadletterErr is why the deadletter table did not take it, nil for a writer that has
// none.
func LoseAuditEvent(ctx context.Context, lost metric.Int64Counter, reason string, ev *domain.AuditEvent, cause, deadletterErr error) {
	msg := "audit event write failed, event lost"
	attrs := []any{
		"action", ev.Action,
		"resource_type", ev.ResourceType,
		"resource_id", ev.ResourceID,
		keyProjectID, ev.ProjectID,
		"actor_id", ev.ActorID,
		"details", string(RedactAuditDetails(ev.Details)),
		"primary_error", cause.Error(),
	}
	if deadletterErr != nil {
		msg = "audit event deadletter write ALSO failed, event lost"
		attrs = append(attrs, "deadletter_error", deadletterErr)
	}
	slog.ErrorContext(ctx, msg, attrs...)
	if lost != nil {
		lost.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
	}
}
