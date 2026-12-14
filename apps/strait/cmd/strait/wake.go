package main

import (
	"context"

	"strait/internal/wake"
)

// startWaker sends the node's wakes until the returned function is called. It
// outlives ctx, so commits made while the services drain still wake their
// listeners; stop it after they have returned and before the pool closes.
func startWaker(ctx context.Context, waker *wake.Waker, db wake.Execer) (stop func()) {
	loops := newLoopGroup(ctx)
	loops.Go("wake sender", func(ctx context.Context) { waker.Run(ctx, db) })
	return loops.stop
}
