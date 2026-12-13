package queue

import (
	"context"

	"strait/internal/domain"
	"strait/internal/store"
)

type deferRouteSetupKey struct{}

// DeferRouteSetup is for a caller that enqueues on its own transaction through
// EnqueueInTx or EnqueueThrottledBatchInTx: under the returned context, a route
// this process has not set up is an *UnpreparedRoutesError and no connection
// besides the caller's is taken.
func DeferRouteSetup(ctx context.Context) context.Context {
	return context.WithValue(ctx, deferRouteSetupKey{}, true)
}

func routeSetupDeferred(ctx context.Context) bool {
	deferred, _ := ctx.Value(deferRouteSetupKey{}).(bool)
	return deferred
}

// EnqueueThrottledBatchInTx creates runs on the caller's transaction under the
// same enqueue backpressure as EnqueueInTx, in one round trip for the inserts
// and one per project for the tokens. The tokens of the batch are taken from the
// bucket together, so a batch the bucket cannot hold is refused whole and
// admits none of its runs. It reads and writes only through tx.
func (q *PgQueQueue) EnqueueThrottledBatchInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
	if len(runs) == 1 {
		return q.EnqueueInTx(ctx, tx, runs[0])
	}
	leaseCtx, stored := leasesOnHeldTx(ctx)
	err := q.enqueueThrottledBatch(leaseCtx, tx, runs)
	stored(err == nil)
	return err
}

func (q *PgQueQueue) enqueueThrottledBatch(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
	if err := q.consumeBatchBackpressure(ctx, tx, runs, "enqueue batch in tx"); err != nil {
		return err
	}
	normalizePgQueEnqueueStatuses(runs)
	_, err := q.enqueueBatchOnTx(ctx, tx, runs)
	return err
}
