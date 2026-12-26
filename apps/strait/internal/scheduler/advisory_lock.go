package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"strait/internal/store"
)

// leaderRetryInterval is how often a process that does not lead asks for the lock of a loop
// that RunAsLeader runs.
const leaderRetryInterval = time.Second

// RunAsLeader runs lead while this process holds the lock, and asks for the lock again when
// lead returns, until ctx is canceled. The context of lead ends with the lock's session, so a
// lead that returns then never works beside the next holder for longer than the liveness
// bounds of store.LockSessionLiveness allow. The lock session is held for as long as lead
// runs: a loop started here counts in config.DBResidentLockSessions.
func RunAsLeader(ctx context.Context, locker AdvisoryLocker, lockID int64, name string, lead func(context.Context) error) {
	for ctx.Err() == nil {
		acquired, err := runWithOptionalAdvisoryLock(ctx, locker, lockID, lead)
		if err != nil && ctx.Err() == nil {
			slog.Warn("leader stopped", "singleton", name, "error", err)
		}
		if !acquired || err != nil {
			sleepContext(ctx, leaderRetryInterval)
		}
	}
}

func runWithOptionalAdvisoryLock(ctx context.Context, locker AdvisoryLocker, lockID int64, fn func(context.Context) error) (acquired bool, err error) {
	if fn == nil {
		return false, fmt.Errorf("advisory lock %d: fn is nil", lockID)
	}
	if locker == nil {
		return true, fn(ctx)
	}
	if runner, ok := locker.(AdvisoryLockRunner); ok {
		return runner.RunWithAdvisoryLock(ctx, lockID, fn)
	}
	pass, end, err := store.EnterLeaderPass(ctx, lockID)
	if err != nil {
		return false, err
	}
	defer end()

	acquired, err = locker.TryAdvisoryLock(ctx, lockID)
	if err != nil || !acquired {
		return acquired, err
	}

	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if releaseErr := locker.ReleaseAdvisoryLock(releaseCtx, lockID); releaseErr != nil {
			err = errors.Join(err, fmt.Errorf("release advisory lock %d: %w", lockID, releaseErr))
		}
	}()

	return true, fn(pass)
}
