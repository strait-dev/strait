package workers

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGroupCommit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("items that arrive during a statement share the next, each with its own answer", func(t *testing.T) {
		t.Parallel()
		var sizes []int
		hold := make(chan struct{})
		g := &groupCommit[int, int]{do: func(_ context.Context, items []int) ([]int, error) {
			if len(sizes) == 0 {
				<-hold
			}
			sizes = append(sizes, len(items))
			answers := make([]int, len(items))
			for i, item := range items {
				answers[i] = item * 2
			}
			return answers, nil
		}}
		var wg conc.WaitGroup
		add := func(i int) {
			got, err := g.add(ctx, i)
			if assert.NoError(t, err) {
				assert.Equal(t, i*2, got)
			}
		}
		wg.Go(func() { add(0) })
		require.Eventually(t, func() bool { g.mu.Lock(); defer g.mu.Unlock(); return g.running }, time.Second, time.Millisecond)
		for i := 1; i <= groupCommitMax+5; i++ {
			wg.Go(func() { add(i) })
		}
		require.Eventually(t, func() bool { return waitingIn(g) == groupCommitMax+5 }, 5*time.Second, time.Millisecond)
		close(hold)
		wg.Wait()
		assert.Equal(t, []int{1, groupCommitMax, 5}, sizes)
	})

	t.Run("a failed or short statement answers every item with an error and the next still runs", func(t *testing.T) {
		t.Parallel()
		calls := 0
		g := &groupCommit[int, int]{do: func(context.Context, []int) ([]int, error) {
			calls++
			switch calls {
			case 1:
				return nil, errors.New("locked")
			case 2:
				return nil, nil
			case 3:
				panic("bug")
			default:
				return []int{7}, nil
			}
		}}
		_, err := g.add(ctx, 1)
		require.ErrorContains(t, err, "locked")
		_, err = g.add(ctx, 1)
		require.ErrorIs(t, err, errGroupNotDone)
		require.Panics(t, func() { _, _ = g.add(ctx, 1) })
		got, err := g.add(ctx, 1)
		require.NoError(t, err)
		assert.Equal(t, 7, got)
	})

	t.Run("a caller that is gone before it joins does nothing", func(t *testing.T) {
		t.Parallel()
		g := &groupCommit[int, int]{do: func(context.Context, []int) ([]int, error) { panic("not called") }}
		gone, cancel := context.WithCancel(ctx)
		cancel()
		_, err := g.add(gone, 1)
		require.ErrorIs(t, err, context.Canceled)
	})
}
