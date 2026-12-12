package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// IdleLeaseOfLockSession takes the lock on one connection of pool the way
// RunWithAdvisoryLock does and reads the session's idle timeout while the lock is
// held and after it is released.
func IdleLeaseOfLockSession(ctx context.Context, pool *pgxpool.Pool, lockID int64, live LockSessionLiveness) (held, released string, err error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return "", "", err
	}
	defer conn.Release()
	read := func() (setting string, err error) {
		err = conn.QueryRow(ctx, `SELECT current_setting('idle_session_timeout')`).Scan(&setting)
		return setting, err
	}
	acquired, err := takeSessionLock(ctx, conn, lockID, live)
	if err != nil || !acquired {
		return "", "", fmt.Errorf("take lock: acquired=%v: %w", acquired, err)
	}
	if held, err = read(); err != nil {
		return "", "", err
	}
	if err := releaseSessionLock(ctx, conn, lockID); err != nil {
		return "", "", err
	}
	released, err = read()
	return held, released, err
}
