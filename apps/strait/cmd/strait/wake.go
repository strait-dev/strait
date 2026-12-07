package main

import (
	"context"

	"strait/internal/wake"

	"github.com/sourcegraph/conc"
)

// startWaker sends the node's wakes until the returned function is called. It
// outlives ctx, so commits made while the services drain still wake their
// listeners; stop it after they have returned and before the pool closes.
func startWaker(ctx context.Context, waker *wake.Waker, db wake.Execer) (stop func()) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	var wg conc.WaitGroup
	wg.Go(func() { waker.Run(ctx, db) })
	return func() {
		cancel()
		wg.Wait()
	}
}
