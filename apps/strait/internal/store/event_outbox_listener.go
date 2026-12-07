package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	// outboxChannel is notified by the insert trigger of event_outbox.
	outboxChannel = "strait_outbox"
	// outboxRelayLockID is the session advisory lock that makes one relay the
	// leader.
	outboxRelayLockID int64 = 900_100_040

	outboxDialTimeout = 10 * time.Second
)

// OutboxListener is the relay's own database session. It holds the leader lock
// and receives notifications, both of which belong to one server session, so it
// must reach PostgreSQL directly and never through a transaction-mode pooler.
type OutboxListener struct {
	conn *pgx.Conn
}

// DialOutboxListener opens a session at databaseURL.
func DialOutboxListener(ctx context.Context, databaseURL string) (*OutboxListener, error) {
	cfg, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse outbox listener url: %w", err)
	}
	cfg.ConnectTimeout = outboxDialTimeout
	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = map[string]string{}
	}
	cfg.RuntimeParams["application_name"] = "strait-outbox-relay"
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect outbox listener: %w", err)
	}
	return &OutboxListener{conn: conn}, nil
}

// TryLead takes the relay's leader lock if no other session holds it. The lock
// lasts until the session closes.
func (l *OutboxListener) TryLead(ctx context.Context) (bool, error) {
	var leader bool
	if err := l.conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, outboxRelayLockID).Scan(&leader); err != nil {
		return false, fmt.Errorf("take outbox relay lock: %w", err)
	}
	return leader, nil
}

// Listen subscribes the session to outbox notifications.
func (l *OutboxListener) Listen(ctx context.Context) error {
	if _, err := l.conn.Exec(ctx, "LISTEN "+outboxChannel); err != nil {
		return fmt.Errorf("listen for outbox events: %w", err)
	}
	return nil
}

// Wait returns when a notification arrives or the timeout passes. Notifications
// that queued up meanwhile are taken together. An error means the session is no
// longer usable.
func (l *OutboxListener) Wait(ctx context.Context, timeout time.Duration) error {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_, err := l.conn.WaitForNotification(waitCtx)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// A deadline leaves the session usable.
		if waitCtx.Err() != nil && !l.conn.IsClosed() {
			return l.ping(ctx)
		}
		return fmt.Errorf("wait for outbox notification: %w", err)
	}
	// Drain what is already buffered, without waiting for more.
	for {
		drainCtx, drainCancel := context.WithTimeout(ctx, time.Millisecond)
		_, drainErr := l.conn.WaitForNotification(drainCtx)
		drainCancel()
		if drainErr != nil {
			// An empty buffer ends the drain; a broken session fails the next wait.
			return nil
		}
	}
}

// ping finds a session that died without the socket noticing.
func (l *OutboxListener) ping(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, outboxDialTimeout)
	defer cancel()
	if err := l.conn.Ping(pingCtx); err != nil {
		return fmt.Errorf("ping outbox listener: %w", err)
	}
	return nil
}

// Close ends the session, which releases the leader lock.
func (l *OutboxListener) Close(ctx context.Context) error {
	if err := l.conn.Close(ctx); err != nil {
		return fmt.Errorf("close outbox listener: %w", err)
	}
	return nil
}
