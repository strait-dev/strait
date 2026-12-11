//nolint:forcetypeassert // a wrong type in a test double fails the test either way
package queue

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestDUR311_ALeaseRefillSurvivesItsLeaderCanceling(t *testing.T) {
	t.Parallel()

	t.Run("DUR-311 a waiter with a live context is not failed by the canceled leader", func(t *testing.T) {
		t.Parallel()

		var calls atomic.Int64
		started := make(chan struct{})
		db := &mockDBTX{
			queryRowFn: func(ctx context.Context, _ string, _ ...any) pgx.Row {
				if calls.Add(1) == 1 {
					close(started)
					<-ctx.Done()
					return &mockRow{scanFn: func(...any) error { return ctx.Err() }}
				}
				return &mockRow{scanFn: func(dest ...any) error {
					*dest[0].(*int) = 90
					*dest[1].(*int) = 100
					*dest[2].(*int) = 100
					return nil
				}}
			},
		}
		b := NewBackpressure(db, BackpressureConfig{
			DefaultMaxTokens:    100,
			DefaultRefillPerSec: 100,
			LocalLeaseSize:      10,
		}, true)

		leaderCtx, cancelLeader := context.WithCancel(context.Background())
		defer cancelLeader()
		leaderErr := make(chan error, 1)
		go func() { leaderErr <- b.TryConsume(leaderCtx, "project-cancel") }()
		<-started

		waiterCtx, cancelWaiter := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelWaiter()
		waiterErr := make(chan error, 1)
		go func() { waiterErr <- b.TryConsume(waiterCtx, "project-cancel") }()

		// Give the waiter time to attach to the leader's refill before it is canceled.
		time.Sleep(50 * time.Millisecond)
		cancelLeader()

		require.ErrorIs(t, <-leaderErr, context.Canceled, "the leader reports its own cancellation")
		require.NoError(t, <-waiterErr, "the waiter refills for itself instead of inheriting the leader's cancellation")
		require.EqualValues(t, 2, calls.Load())
	})

	t.Run("DUR-311 a waiter whose own context ends still returns its own error", func(t *testing.T) {
		t.Parallel()

		started := make(chan struct{})
		var once atomic.Bool
		db := &mockDBTX{
			queryRowFn: func(ctx context.Context, _ string, _ ...any) pgx.Row {
				if once.CompareAndSwap(false, true) {
					close(started)
				}
				<-ctx.Done()
				return &mockRow{scanFn: func(...any) error { return ctx.Err() }}
			},
		}
		b := NewBackpressure(db, BackpressureConfig{
			DefaultMaxTokens:    100,
			DefaultRefillPerSec: 100,
			LocalLeaseSize:      10,
		}, true)

		leaderCtx := t.Context()
		go func() { _ = b.TryConsume(leaderCtx, "project-own") }()
		<-started

		waiterCtx, cancelWaiter := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancelWaiter()
		require.ErrorIs(t, b.TryConsume(waiterCtx, "project-own"), context.DeadlineExceeded)
	})
}
