package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"strait/internal/wake"
)

const (
	// outboxChannel is notified after a transaction that wrote events commits.
	outboxChannel = wake.Outbox
	// OutboxRelayLockID is the session advisory lock that makes one relay the
	// leader. It is in the registry of scheduler.Singletons.
	OutboxRelayLockID int64 = 900_100_040

	outboxDialTimeout = 10 * time.Second
	// outboxDrainWindow is how long a wake gathers further notifications.
	outboxDrainWindow = time.Millisecond
)

// OutboxListener is the relay's own database session. It holds the leader lock
// and receives notifications, both of which belong to one server session, so it
// must reach PostgreSQL directly and never through a transaction-mode pooler.
//
// The relay session follows the same LockSessionLiveness as every other leader
// lock: the server ends a session that stays quiet for Lease, which frees the
// leader lock, and the relay pings every PingInterval and stops leading when a
// ping fails or takes longer than PingTimeout. A notification does not count as
// the session sending something, so a leader calls Keepalive while it is busy.
type OutboxListener struct {
	conn *pgx.Conn
	live LockSessionLiveness
	// lastSent is when the session last made a round trip.
	lastSent time.Time
	// leading is set while the session holds the leader lock.
	leading bool
}

// DialOutboxListener opens a session at databaseURL with the default liveness.
func DialOutboxListener(ctx context.Context, databaseURL string) (*OutboxListener, error) {
	return DialOutboxListenerWith(ctx, databaseURL, DefaultLockSessionLiveness)
}

// DialOutboxListenerWith opens a session at databaseURL that follows live.
func DialOutboxListenerWith(ctx context.Context, databaseURL string, live LockSessionLiveness) (*OutboxListener, error) {
	// The session serves nothing but leading, so a failed dial is a failed ask.
	leaders.asks(OutboxRelayLockID)
	live = live.orDefault()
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
	if _, err := conn.Exec(ctx, fmt.Sprintf("SET idle_session_timeout = %d", max(live.Lease.Milliseconds(), 1))); err != nil {
		closeErr := conn.Close(ctx)
		return nil, errors.Join(fmt.Errorf("limit outbox listener idle time: %w", err), closeErr)
	}
	return &OutboxListener{conn: conn, live: live, lastSent: time.Now()}, nil
}

// TryLead takes the relay's leader lock if no other session holds it. The lock
// lasts until the session ends.
func (l *OutboxListener) TryLead(ctx context.Context) (bool, error) {
	var leader bool
	if err := l.conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, OutboxRelayLockID).Scan(&leader); err != nil {
		return false, fmt.Errorf("take outbox relay lock: %w", err)
	}
	l.lastSent = time.Now()
	l.leading = leader
	leaders.answered(OutboxRelayLockID, leader)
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
		woken, err := l.waitForNotification(ctx, min(time.Until(deadline), l.live.PingInterval))
		if err != nil {
			return err
		}
		if woken {
			return l.Keepalive(ctx)
		}
		// A round trip after a session has been quiet for PingInterval also finds one
		// that died without the socket noticing. A shorter wait than that is not
		// a reason to ask: the relay waits a few times a second while idle, and each
		// round trip is a transaction the database counts.
		if err := l.Keepalive(ctx); err != nil {
			return err
		}
		if !time.Now().Before(deadline) {
			return nil
		}
	}
}

// Keepalive makes a round trip when the session has been quiet for a while, so
// the server does not end it as idle. An error means the session is gone, and
// the leader lock with it.
func (l *OutboxListener) Keepalive(ctx context.Context) error {
	if time.Since(l.lastSent) < l.live.PingInterval {
		return nil
	}
	return l.ping(ctx)
}

// Close ends the session, which releases the leader lock.
func (l *OutboxListener) Close(ctx context.Context) error {
	if l.leading {
		l.leading = false
		leaders.gaveUp(OutboxRelayLockID, l.conn.IsClosed())
	}
	if err := l.conn.Close(ctx); err != nil {
		return fmt.Errorf("close outbox listener: %w", err)
	}
	return nil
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

func (l *OutboxListener) ping(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, l.live.PingTimeout)
	defer cancel()
	if err := l.conn.Ping(pingCtx); err != nil {
		return fmt.Errorf("ping outbox listener: %w", err)
	}
	l.lastSent = time.Now()
	return nil
}
