package scheduler

import (
	"context"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
)

// triggerRetryQueue retries a throttled enqueue that has no transaction of its
// own, as every background source does.
type triggerRetryQueue struct{ queue.Queue }

func (q triggerRetryQueue) Enqueue(ctx context.Context, run *domain.JobRun) error {
	return queue.EnqueueWithRetry(ctx, q.Queue, run, queue.DefaultInternalEnqueueRetryConfig())
}

// triggerAcceptedRun creates a run whose trigger was accepted earlier: a cron
// fire, a debounce or a batch. Its key is derived from that trigger, so a held
// key returns domain.ErrIdempotencyConflict and means the run exists. A nil tx
// commits the run on its own.
func triggerAcceptedRun(ctx context.Context, q queue.Queue, tx store.DBTX, run *domain.JobRun) error {
	if q == nil {
		tx = nil
	}
	_, err := runs.NewTriggerer(nil, triggerRetryQueue{Queue: q}).Trigger(ctx, runs.TriggerRequest{
		Run:      run,
		Tx:       tx,
		Deferred: true,
	})
	return err
}
