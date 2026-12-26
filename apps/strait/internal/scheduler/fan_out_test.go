package scheduler

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

func TestFanOut(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-025 every item is tried after a cancel halfway, and sees it", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		got := make([]string, 6)
		fanOut(ctx, 2, "item", len(got), func(ctx context.Context, i int) {
			if i == 1 {
				cancel()
			}
			got[i] = strconv.Itoa(i)
			if i > 3 {
				assert.ErrorIs(t, ctx.Err(), context.Canceled)
			}
		})
		assert.Equal(t, []string{"0", "1", "2", "3", "4", "5"}, got)
	})

	t.Run("DUR-314 a panic stops no other item and is raised again with its stack", func(t *testing.T) {
		t.Parallel()
		var ran atomic.Int32
		raised := func() (v any) {
			defer func() { v = recover() }()
			fanOut(t.Context(), 1, "item", 4, func(ctx context.Context, i int) {
				if i == 0 {
					panic("bad row")
				}
				assert.False(t, contextDone(ctx))
				ran.Add(1)
			})
			return nil
		}()
		assert.EqualValues(t, 3, ran.Load())
		err, ok := raised.(error)
		require.True(t, ok, "the supervisor of the component must see the panic")
		require.ErrorContains(t, err, "bad row")
		require.ErrorContains(t, err, "fan_out_test.go")
	})

	t.Run("TRIG-025 no items is no work", func(t *testing.T) {
		t.Parallel()
		fanOut(t.Context(), 2, "item", 0, func(context.Context, int) { t.Error("called without an item") })
	})
}

func TestTRIG025_FailuresOfShards(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-025 the errors of two shards are both returned", func(t *testing.T) {
		t.Parallel()
		first, second := errors.New("shard 0 failed"), errors.New("shard 1 failed")
		var together sync.WaitGroup // both shards run before one of them fails
		together.Add(2)
		fake := &shardFakeStore{answer: func(shard, _, _ int) (store.DueSchedules, error) {
			together.Done()
			together.Wait()
			if shard == 0 {
				return store.DueSchedules{}, first
			}
			return store.DueSchedules{}, second
		}}
		cs := NewCronScheduler(fake, &mockQueue{}, nil).WithFireWorkers(2)
		_, err := cs.fireDueShards(t.Context(), time.Now().Add(time.Minute))
		require.ErrorIs(t, err, first)
		require.ErrorIs(t, err, second)
	})

	t.Run("DUR-314 a panic of a shard reaches the supervisor of the component", func(t *testing.T) {
		t.Parallel()
		fake := &shardFakeStore{answer: func(shard, _, _ int) (store.DueSchedules, error) {
			if shard == 1 {
				panic("bad schedule")
			}
			return store.DueSchedules{}, nil
		}}
		cs := NewCronScheduler(fake, &mockQueue{}, nil).WithFireWorkers(2)
		assert.Panics(t, func() { _, _ = cs.fireDueShards(t.Context(), time.Now().Add(time.Minute)) })
	})
}
