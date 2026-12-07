package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"strait/internal/wake"

	"github.com/jackc/pgx/v5"
)

const (
	// outboxChannel is notified after a transaction that wrote events commits.
	outboxChannel = wake.Outbox
	// outboxRelayLockID is the session advisory lock that makes one relay the
	// leader.
	outboxRelayLockID int64 = 900_100_040

	outboxDialTimeout = 10 * time.Second
	// outboxDrainWindow is how long a wake gathers further notifications.
	outboxDrainWindow = time.Millisecond

	// outboxIdleTimeout is how long the server keeps a relay session that sends
	// nothing. The leader lock lasts as long as the session, so this bounds how
	// long a relay that stopped running keeps another one from taking over.
	outboxIdleTimeout = 30 * time.Second
	// outboxKeepalive is how often a running relay sends something. It leaves
	// room for several late round trips inside outboxIdleTimeout.
	outboxKeepalive = 5 * time.Second
)

// OutboxListener is the relay's own database session. It holds the leader lock
// and receives notifications, both of which belong to one server session, so it
// must reach PostgreSQL directly and never through a transaction-mode pooler.
//
// The server ends the session when it stays quiet for outboxIdleTimeout. A
// notification does not count as the session sending something, so a leader
// calls Keepalive while it is busy.
type OutboxListener struct {
	conn *pgx.Conn
	// lastSent is when the session last made a round trip.
	lastSent time.Time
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
	// SET takes no bind parameters; the value is a constant of this file.
	if _, err := conn.Exec(ctx, fmt.Sprintf("SET idle_session_timeout = %d", outboxIdleTimeout.Milliseconds())); err != nil {
		closeErr := conn.Close(ctx)
		return nil, errors.Join(fmt.Errorf("limit outbox listener idle time: %w", err), closeErr)
	}
	return &OutboxListener{conn: conn, lastSent: time.Now()}, nil
}

// TryLead takes the relay's leader lock if no other session holds it. The lock
// lasts until the session ends.
func (l *OutboxListener) TryLead(ctx context.Context) (bool, error) {
	var leader bool
	if err := l.conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, outboxRelayLockID).Scan(&leader); err != nil {
		return false, fmt.Errorf("take outbox relay lock: %w", err)
	}
	l.lastSent = time.Now()
	return leader, nil
}

// TakeFence raises the relay fence on this session and returns the new value. It
// waits for a pass in progress to finish. The leader lock is the session's, so a
// session that has ended can raise nothing and a replaced leader cannot fence off
// its successor.
func (l *OutboxListener) TakeFence(ctx context.Context, system SystemScope) (int64, error) {
	fence, err := New(l.conn).AcquireOutboxFence(ctx, system)
	if err != nil {
		return 0, err
	}
	l.lastSent = time.Now()
	return fence, nil
}

// Listen subscribes the session to outbox notifications.
func (l *OutboxListener) Listen(ctx context.Context) error {
	if _, err := l.conn.Exec(ctx, "LISTEN "+outboxChannel); err != nil {
		return fmt.Errorf("listen for outbox events: %w", err)
	}
	l.lastSent = time.Now()
	return nil
}

// Wait returns when a notification arrives or the timeout passes. Notifications
// that queued up meanwhile are taken together. An error means the session is no
// longer usable.
func (l *OutboxListener) Wait(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		woken, err := l.waitForNotification(ctx, min(time.Until(deadline), outboxKeepalive))
		if err != nil {
			return err
		}
		if woken {
			return l.Keepalive(ctx)
		}
		// A round trip after a quiet wait also finds a session that died
		// without the socket noticing.
		if err := l.ping(ctx); err != nil {
			return err
		}
		if !time.Now().Before(deadline) {
			return nil
		}
	}
}

// waitForNotification waits up to timeout and reports whether a notification
// arrived.
func (l *OutboxListener) waitForNotification(ctx context.Context, timeout time.Duration) (bool, error) {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_, err := l.conn.WaitForNotification(waitCtx)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		// A deadline leaves the session usable.
		if waitCtx.Err() != nil && !l.conn.IsClosed() {
			return false, nil
		}
		return false, fmt.Errorf("wait for outbox notification: %w", err)
	}
	// Drain what is already buffered. One deadline covers the whole drain, so
	// commits that keep arriving cannot hold off the pass they ask for.
	drainCtx, drainCancel := context.WithTimeout(ctx, outboxDrainWindow)
	defer drainCancel()
	for {
		if _, drainErr := l.conn.WaitForNotification(drainCtx); drainErr != nil {
			// The deadline ends the drain; a broken session fails the next
			// round trip.
			return true, nil
		}
	}
}

// Keepalive makes a round trip when the session has been quiet for a while, so
// the server does not end it as idle. An error means the session is gone, and
// the leader lock with it.
func (l *OutboxListener) Keepalive(ctx context.Context) error {
	if time.Since(l.lastSent) < outboxKeepalive {
		return nil
	}
	return l.ping(ctx)
}

func (l *OutboxListener) ping(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, outboxDialTimeout)
	defer cancel()
	if err := l.conn.Ping(pingCtx); err != nil {
		return fmt.Errorf("ping outbox listener: %w", err)
	}
	l.lastSent = time.Now()
	return nil
}

// Close ends the session, which releases the leader lock.
func (l *OutboxListener) Close(ctx context.Context) error {
	if err := l.conn.Close(ctx); err != nil {
		return fmt.Errorf("close outbox listener: %w", err)
	}
	return nil
}
