package queue

import (
	"context"

	"strait/internal/domain"
	"strait/internal/store"
)

// Creating a route takes a pool connection of its own. A caller that waits for
// one while it holds a transaction can stall the pool, because the other
// connections may all be waiting for a row that transaction locked. Such a
// caller enqueues under DeferRouteSetup, and on a ColdRouteError rolls back,
// calls PrepareRoute with no transaction held and runs its transaction again.
// A route is created once per process.

// ColdRouteError says that an enqueue under DeferRouteSetup needs a route this
// process has not created.
type ColdRouteError struct {
	RouteKey string
}

func (e *ColdRouteError) Error() string {
	return "pgque route is not created yet: " + e.RouteKey
}

type deferRouteSetupKey struct{}

// DeferRouteSetup makes an enqueue under the returned context fail with a
// ColdRouteError where it would have created a route.
func DeferRouteSetup(ctx context.Context) context.Context {
	return context.WithValue(ctx, deferRouteSetupKey{}, true)
}

func routeSetupDeferred(ctx context.Context) bool {
	deferred, _ := ctx.Value(deferRouteSetupKey{}).(bool)
	return deferred
}

// PrepareRoute creates the route a ColdRouteError named.
func (q *PgQueQueue) PrepareRoute(ctx context.Context, routeKey string) error {
	state := q.routeState(routeKey)
	return q.ensureRouteCached(ctx, state, routeKey, state.queueName)
}

// EnqueueThrottledBatchInTx creates runs on the caller's transaction under the
// same enqueue backpressure as EnqueueInTx, in one round trip for the inserts.
// It reads and writes only through tx.
func (q *PgQueQueue) EnqueueThrottledBatchInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
	if len(runs) == 1 {
		return q.EnqueueInTx(ctx, tx, runs[0])
	}
	for _, run := range runs {
		if err := q.runWriter.consumeBackpressure(ctx, tx, run, "enqueue batch in tx"); err != nil {
			return err
		}
	}
	normalizePgQueEnqueueStatuses(runs)
	_, err := q.enqueueBatchOnTx(ctx, tx, runs)
	return err
}
