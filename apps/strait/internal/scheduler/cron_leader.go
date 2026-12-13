package scheduler

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/sourcegraph/conc/pool"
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
		behind, err := cs.fireDueShards(ctx, term)
		if err != nil {
			return err
		}
		if behind {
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

// fireDueShards fires what is due, one worker for each shard of the projects, and
// reports whether the schedules due were more than the term let it take.
func (cs *CronScheduler) fireDueShards(ctx context.Context, term time.Time) (behind bool, err error) {
	shards := cs.workers()
	if shards == 1 {
		taken, err := cs.FireDue(ctx)
		return taken >= cs.batchLimit(), err
	}
	var stillDue atomic.Bool
	workers := pool.New().WithContext(ctx).WithCancelOnError().WithMaxGoroutines(shards)
	for shard := range shards {
		workers.Go(func(ctx context.Context) error {
			left, err := cs.drainCronShard(ctx, shard, shards, term)
			if left {
				stillDue.Store(true)
			}
			return err
		})
	}
	err = workers.Wait()
	return stillDue.Load(), err
}

// drainCronShard fires the shard until nothing is due or the term is over, and reports
// whether the term left schedules due.
func (cs *CronScheduler) drainCronShard(ctx context.Context, shard, shards int, term time.Time) (bool, error) {
	for {
		taken, err := cs.fireDueShard(ctx, shard, shards)
		if err != nil {
			return false, err
		}
		if taken < cs.batchLimit() {
			return false, nil
		}
		if !time.Now().Before(term) || contextDone(ctx) {
			return true, nil
		}
	}
}

// contextDone reports whether ctx has ended, without handing the error to a caller
// that treats the end of a term as a normal stop.
func contextDone(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

func sleepContext(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
