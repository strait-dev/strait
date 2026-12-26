package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/leonardomso/tick"
)

// ErrLockSessionLost means the session that holds an advisory lock stopped
// answering, so the holder stopped leading and gave the session up.
var ErrLockSessionLost = errors.New("advisory lock session lost")

// LockSessionLiveness bounds how long the holder of an advisory lock and the
// server take to notice that the session between them died silently (a dropped
// route, a frozen host), when neither end saw a close.
//
// The lock lasts as long as its session. The holder pings the session every
// PingInterval, which also keeps the server from ending it, and stops leading
// when a ping fails or takes longer than PingTimeout: within
// PingInterval + PingTimeout. The server ends a session that sent nothing for
// Lease, which frees the lock: no earlier than Lease - PingInterval after the
// network died, and no later than Lease. The holder stops first when
// Lease > 2*PingInterval + PingTimeout, so a standby never leads beside it.
type LockSessionLiveness struct {
	PingInterval time.Duration
	PingTimeout  time.Duration
	Lease        time.Duration
}

// DefaultLockSessionLiveness: a holder stops within 10 s, and a standby takes the
// lock within 20 s of the network dying, plus its own retry interval.
var DefaultLockSessionLiveness = LockSessionLiveness{
	PingInterval: 5 * time.Second,
	PingTimeout:  5 * time.Second,
	Lease:        20 * time.Second,
}

// LeaderNoticesWithin is the longest a holder takes to stop after its session died.
func (l LockSessionLiveness) LeaderNoticesWithin() time.Duration {
	return l.PingInterval + l.PingTimeout
}

// ServerFreesNoEarlierThan is the shortest the server takes to end a session whose
// network died, and Lease is the longest.
func (l LockSessionLiveness) ServerFreesNoEarlierThan() time.Duration {
	return l.Lease - l.PingInterval
}

func (l LockSessionLiveness) orDefault() LockSessionLiveness {
	if l == (LockSessionLiveness{}) {
		return DefaultLockSessionLiveness
	}
	return l
}

// SetLockSessionLiveness replaces the bounds of RunWithAdvisoryLock.
func (q *Queries) SetLockSessionLiveness(l LockSessionLiveness) {
	q.lockLiveness = l
}

// takeSessionLock asks for the lock on conn and gives the session its lease. The
// setting lasts for the session, so releaseSessionLock puts it back before the
// connection returns to its pool.
func takeSessionLock(ctx context.Context, conn *pgxpool.Conn, lockID int64, live LockSessionLiveness) (bool, error) {
	var acquired bool
	var lease string
	err := conn.QueryRow(ctx, `
		SELECT pg_try_advisory_lock($1), set_config('idle_session_timeout', $2, false)`,
		lockID, strconv.FormatInt(max(live.Lease.Milliseconds(), 1), 10),
	).Scan(&acquired, &lease)
	if err != nil {
		return false, fmt.Errorf("pg_try_advisory_lock: %w", err)
	}
	return acquired, nil
}

func releaseSessionLock(ctx context.Context, conn *pgxpool.Conn, lockID int64) error {
	var released bool
	var lease *string
	if err := conn.QueryRow(ctx, `
		SELECT pg_advisory_unlock($1), set_config('idle_session_timeout', NULL, false)`, lockID,
	).Scan(&released, &lease); err != nil {
		return fmt.Errorf("pg_advisory_unlock: %w", err)
	}
	if !released {
		return fmt.Errorf("pg_advisory_unlock: lock %d was not held by pinned connection", lockID)
	}
	return nil
}

// errLockWatcherFailed ends the work of a holder whose session nobody pings any more:
// the server will end that session and give the lock to another holder.
var errLockWatcherFailed = fmt.Errorf("%w: its watcher failed", ErrLockSessionLost)

// watchBeside runs watchLockSession on a goroutine of its own, beside the work of the
// holder, and calls lost when the session is gone. The returned function ends the
// watcher and waits for it. The work stays on the goroutine of its caller, so a panic
// in it goes straight up.
func watchBeside(ctx context.Context, conn *pgxpool.Conn, live LockSessionLiveness, lost context.CancelCauseFunc) (stop func()) {
	done := make(chan struct{})
	// A ping must not fail because the caller canceled.
	watcher := tick.Open(context.WithoutCancel(ctx), 1)
	watcher.Go("lock-session-watcher", func(context.Context) (tick.None, error) {
		cause := errLockWatcherFailed // unless the watcher returns
		defer func() {
			if cause != nil {
				lost(cause)
			}
		}()
		cause = watchLockSession(done, conn, live)
		return tick.None{}, nil
	})
	return func() {
		close(done)
		if err := watcher.Close(context.WithoutCancel(ctx)); err != nil {
			slog.ErrorContext(ctx, "watcher of a leader lock session failed", "error", err)
		}
	}
}

// watchLockSession pings conn every PingInterval until stop closes, and returns
// ErrLockSessionLost when a ping fails or takes longer than PingTimeout. A ping in
// flight is never interrupted by stop: canceling a statement closes the
// connection, and with it the lock.
//
//nolint:contextcheck,nolintlint // canceling a ping closes the connection, so a ping has its own timeout.
func watchLockSession(stop <-chan struct{}, conn *pgxpool.Conn, live LockSessionLiveness) error {
	ticker := time.NewTicker(live.PingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return nil
		case <-ticker.C:
		}
		pingCtx, cancel := context.WithTimeout(context.Background(), live.PingTimeout)
		_, err := conn.Exec(pingCtx, "SELECT 1")
		cancel()
		if err != nil {
			return fmt.Errorf("%w: %w", ErrLockSessionLost, err)
		}
	}
}
