package queue

import (
	"context"

	"strait/internal/store"
)

type extraRunWritesKey struct{}

// WithRunWrites makes EnqueueInTx add writes to the statement that creates its
// run, for a caller whose own write belongs with the run: it costs no round trip
// and cannot be left without the run. A write that finds nothing to do reports
// it through its Written method, and the run is created without it.
func WithRunWrites(ctx context.Context, writes ...store.RunWrite) context.Context {
	return context.WithValue(ctx, extraRunWritesKey{}, writes)
}

func extraRunWrites(ctx context.Context) []store.RunWrite {
	writes, _ := ctx.Value(extraRunWritesKey{}).([]store.RunWrite)
	return writes
}
