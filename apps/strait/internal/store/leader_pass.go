package store

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
)

// ErrNestedLeaderLock means a pass that holds a leader lock asked for another one. It would
// hold its lock session while it waited for a second, and enough passes doing that fill the
// lock pool and never move again: see specs/lock-sessions.
var ErrNestedLeaderLock = errors.New("a leader pass must not take a second leader lock")

// panicOnNestedLeaderLock stops a test binary where the mistake is made. A server answers
// with ErrNestedLeaderLock and keeps running.
var panicOnNestedLeaderLock = testing.Testing

type leaderPassKey struct{}

type leaderPass struct {
	lockID int64
	done   atomic.Bool
}

// EnterLeaderPass returns the context a pass under the leader lock lockID runs on, and the
// function that ends the pass. It refuses when ctx belongs to a pass that has not ended.
// Work that outlives its pass may take a lock of its own.
func EnterLeaderPass(ctx context.Context, lockID int64) (context.Context, func(), error) {
	if held, ok := ctx.Value(leaderPassKey{}).(*leaderPass); ok && !held.done.Load() {
		err := fmt.Errorf("lock %d inside the pass of lock %d: %w", lockID, held.lockID, ErrNestedLeaderLock)
		if panicOnNestedLeaderLock() {
			panic(err)
		}
		return nil, nil, err
	}
	pass := &leaderPass{lockID: lockID}
	return context.WithValue(ctx, leaderPassKey{}, pass), func() { pass.done.Store(true) }, nil
}

type longPassKey struct{}

// WithLongPass marks a leader pass that may run for minutes and can wait for its
// turn. Such passes take at most half of the lock sessions that no loop holds all the
// time, so the loops that run every second find one.
func WithLongPass(ctx context.Context) context.Context {
	return context.WithValue(ctx, longPassKey{}, true)
}
