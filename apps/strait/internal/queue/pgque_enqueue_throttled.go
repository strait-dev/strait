package queue

import (
	"context"

	"strait/internal/domain"
	"strait/internal/store"
)

// EnqueueThrottledBatchInTx creates runs on the caller's transaction under the
// same enqueue backpressure as EnqueueInTx, in one round trip for the inserts.
func (q *PgQueQueue) EnqueueThrottledBatchInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
	if len(runs) == 1 {
		return q.EnqueueInTx(ctx, tx, runs[0])
	}
	for _, run := range runs {
		if err := q.runWriter.consumeBackpressure(ctx, tx, run, "enqueue batch in tx"); err != nil {
			return err
		}
	}
	_, err := q.EnqueueBatchInTx(ctx, tx, runs)
	return err
}
