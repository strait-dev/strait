package cache

import (
	"context"
	"fmt"

	"golang.org/x/sync/singleflight"

	"strait/internal/store"
)

// abandonedLoadError is the failure of a load whose own caller gave up.
type abandonedLoadError struct{ error }

func (e abandonedLoadError) Unwrap() error { return e.error }

// LoadOnce runs load once for the callers that ask for key while it runs. The load
// runs on the context of the caller that started it. When that caller gives up, the
// others do not fail with it: one of them starts the load again on its own context.
//
// A caller whose context carries an open transaction loads for itself, on that
// transaction. It holds a connection, and the load it would join may be waiting for one:
// callers like it can hold them all, and then neither side moves. What it loads can be a
// write of its own that is not committed, so load keeps it through KeepLoaded, and until
// then only the same transaction gets it again: it asks the source once for each key.
func LoadOnce[T any](
	ctx context.Context, group *singleflight.Group, key string, load func(context.Context) (T, error),
) (T, error) {
	if store.HoldsConnection(ctx) {
		return loadInTx(ctx, txLoadKey{group: group, key: key}, load)
	}
	var zero T
	for {
		loaded, err, _ := group.Do(key, func() (any, error) {
			value, err := load(ctx)
			if err != nil && ctx.Err() != nil {
				return nil, abandonedLoadError{err}
			}
			return value, err
		})
		if err == nil {
			value, ok := loaded.(T)
			if !ok {
				return zero, fmt.Errorf("shared load of %s returned a %T", key, loaded)
			}
			return value, nil
		}
		abandoned, ok := err.(abandonedLoadError) //nolint:errorlint // Only this function makes one, and it wraps nothing around it.
		if !ok {
			return zero, err
		}
		if ctx.Err() != nil {
			return zero, abandoned.error
		}
	}
}

// txLoadKey names a load that one transaction made for itself.
type txLoadKey struct {
	group *singleflight.Group
	key   string
}

func loadInTx[T any](ctx context.Context, key txLoadKey, load func(context.Context) (T, error)) (T, error) {
	if known, ok := store.RecallInTx(ctx, key); ok {
		if value, ok := known.(T); ok {
			return value, nil
		}
	}
	value, err := load(ctx)
	if err == nil {
		store.RememberInTx(ctx, key, value)
	}
	return value, err
}

// KeepLoaded runs keep, which stores in a cache what a load on ctx has read. A load on an
// open transaction may have read that transaction's own writes, so keep then waits for the
// commit, and does not run when the transaction rolls back.
func KeepLoaded(ctx context.Context, keep func(context.Context)) {
	if store.HoldsConnection(ctx) {
		store.AfterCommit(ctx, keep)
		return
	}
	keep(ctx)
}
