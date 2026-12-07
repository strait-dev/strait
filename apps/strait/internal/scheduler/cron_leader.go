package scheduler

import (
	"context"
	"log/slog"
	"time"
)

const (
	// cronLeaderLockID is the session advisory lock that makes one process the
	// schedule leader.
	cronLeaderLockID int64 = 900_100_061

	// cronLeaderTerm is how long one lock hold lasts before the lock is asked
	// for again, so a leader whose session the server dropped stops by itself.
	cronLeaderTerm = 30 * time.Second

	// cronIdleInterval caps the sleep of the leader, so that a schedule armed
	// meanwhile is seen, and is how often a follower asks for the lock.
	cronIdleInterval = time.Second

	// cronMinWait keeps a leader whose next schedule is already due from
	// spinning.
	cronMinWait = 10 * time.Millisecond
)

// Run fires schedules while this process leads, until ctx is canceled. The other
// processes only ask for the lock.
func (cs *CronScheduler) Run(ctx context.Context) {
	for ctx.Err() == nil {
		acquired, err := runWithOptionalAdvisoryLock(ctx, cs.locker, cronLeaderLockID, cs.lead)
		if err != nil && ctx.Err() == nil {
			slog.Warn("schedule leader stopped", "error", err)
		}
		if !acquired || err != nil {
			sleepContext(ctx, cronIdleInterval)
		}
	}
}

// lead fires due schedules for one term, sleeping until the earliest one is due.
func (cs *CronScheduler) lead(ctx context.Context) error {
	cronMetrics.leader.Record(ctx, 1)
	defer cronMetrics.leader.Record(context.WithoutCancel(ctx), 0)

	term := time.Now().Add(cronLeaderTerm)
	for ctx.Err() == nil && time.Now().Before(term) {
		taken, err := cs.FireDue(ctx)
		if err != nil {
			return err
		}
		if taken >= cronBatchSize {
			continue
		}
		delay, found, err := cs.store.NextScheduleDelay(ctx)
		if err != nil {
			return err
		}
		wait := cronIdleInterval
		if found {
			wait = max(min(delay, cronIdleInterval), cronMinWait)
		}
		sleepContext(ctx, wait)
	}
	return nil
}

func sleepContext(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
