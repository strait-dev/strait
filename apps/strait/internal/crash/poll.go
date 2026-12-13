//go:build crash

package crash

import (
	"context"
	"time"
)

// pollInterval is how often the wait helpers read the database.
const pollInterval = 250 * time.Millisecond

// sleepCtx waits d or until ctx ends.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// pollUntil reads until done reports true for what read returned, or timeout
// passes, and returns the last read with how long it took. A read can fail
// while the server is short of connections right after a kill loop, so a read
// error is retried until the deadline and only then returned. When the
// deadline passes with the last read still not done, the read is returned
// anyway so the caller can report what is unfinished.
func pollUntil[T any](ctx context.Context, timeout time.Duration, read func(context.Context) (T, error), done func(T) bool) (T, time.Duration, error) {
	var zero T
	start := time.Now()
	deadline := start.Add(timeout)
	for {
		v, err := read(ctx)
		switch {
		case err != nil:
			if time.Now().After(deadline) {
				return zero, 0, err
			}
		case done(v) || time.Now().After(deadline):
			return v, time.Since(start), nil
		}
		if err := sleepCtx(ctx, pollInterval); err != nil {
			return zero, 0, err
		}
	}
}
