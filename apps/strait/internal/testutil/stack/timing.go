//go:build integration || crash

package stack

import (
	"context"
	"time"
)

// maxBodyBytes bounds the request and response bodies the harness reads.
const maxBodyBytes = 1 << 20

// The default waits of the stack.
const (
	processReadyWait = 60 * time.Second
	readyPoll        = 50 * time.Millisecond
)

// SleepCtx waits d or until ctx ends.
func SleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
