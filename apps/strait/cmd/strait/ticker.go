package main

import (
	"context"

	"github.com/sourcegraph/conc/pool"

	"strait/internal/queue"
	"strait/internal/scheduler"
	"strait/internal/store"
)

// startQueueTicker runs the background of the ready-event log, which closes batches of ready
// events, redelivers the returned ones and maintains the event tables, on the one engine that
// holds its lock. A claim does not depend on it: it forces the tick that shows it the events
// committed so far, so a gap between two leaders hides none (specs/tickerleader).
func startQueueTicker(g *pool.ContextPool, q *queue.PgQueQueue, locker scheduler.AdvisoryLocker) {
	goPlatform(g, store.PlatformScheduler, func(ctx context.Context) error {
		scheduler.RunAsLeader(ctx, locker, scheduler.QueueTickerLockID, scheduler.QueueTickerName, func(ctx context.Context) error {
			q.RunTicker(ctx)
			return nil
		})
		return nil
	})
}
