package groupcommit

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

func TestGroup(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("items that arrive during a statement share the next, each with its own answer", func(t *testing.T) {
		t.Parallel()
		var sizes []int
		hold := make(chan struct{})
		g := New(func(_ context.Context, items []int) ([]int, error) {
			if len(sizes) == 0 {
				<-hold
			}
			sizes = append(sizes, len(items))
			answers := make([]int, len(items))
			for i, item := range items {
				answers[i] = item * 2
			}
			return answers, nil
		})
		wg := tasks.New(t)
		add := func(i int) {
			got, err := g.Add(ctx, i)
			if assert.NoError(t, err) {
				assert.Equal(t, i*2, got)
			}
		}
		wg.Go(func() { add(0) })
		require.Eventually(t, func() bool { g.mu.Lock(); defer g.mu.Unlock(); return g.running }, time.Second, time.Millisecond)
		for i := 1; i <= MaxBatch+5; i++ {
			wg.Go(func() { add(i) })
		}
		require.Eventually(t, func() bool { return g.Waiting() == MaxBatch+5 }, 5*time.Second, time.Millisecond)
		close(hold)
		wg.Wait()
		assert.Equal(t, []int{1, MaxBatch, 5}, sizes)
	})

	t.Run("a failed or short statement answers every item with an error and the next still runs", func(t *testing.T) {
		t.Parallel()
		calls := 0
		g := New(func(context.Context, []int) ([]int, error) {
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
		})
		_, err := g.Add(ctx, 1)
		require.ErrorContains(t, err, "locked")
		_, err = g.Add(ctx, 1)
		require.ErrorIs(t, err, errNotDone)
		require.Panics(t, func() { _, _ = g.Add(ctx, 1) })
		got, err := g.Add(ctx, 1)
		require.NoError(t, err)
		assert.Equal(t, 7, got)
	})

	t.Run("a caller that is gone before it joins does nothing", func(t *testing.T) {
		t.Parallel()
		g := New(func(context.Context, []int) ([]int, error) { panic("not called") })
		gone, cancel := context.WithCancel(ctx)
		cancel()
		_, err := g.Add(gone, 1)
		require.ErrorIs(t, err, context.Canceled)
	})
}

// heldGroup is a group whose first statement waits for hold, so that a queue forms behind it, and that keeps the
// items of each statement.
type heldGroup struct {
	hold       chan struct{}
	mu         sync.Mutex
	statements [][]string
	starts     []time.Time
}

func (h *heldGroup) do(_ context.Context, items []string) ([]string, error) {
	h.mu.Lock()
	first := len(h.statements) == 0
	h.statements = append(h.statements, slices.Clone(items))
	h.starts = append(h.starts, time.Now())
	h.mu.Unlock()
	if first {
		<-h.hold
	}
	return items, nil
}

func (h *heldGroup) got() [][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.statements)
}

// queueBehind starts the held statement with first, then adds items one by one behind it in that order.
func queueBehind[Out any](t *testing.T, g *Group[string, Out], wg *tasks.Group, first string, items ...string) {
	t.Helper()
	ctx := t.Context()
	wg.Go(func() { _, _ = g.Add(ctx, first) })
	require.Eventually(t, func() bool { g.mu.Lock(); defer g.mu.Unlock(); return g.running && len(g.queue) == 0 }, time.Second, time.Millisecond)
	for i, item := range items {
		wg.Go(func() { _, _ = g.Add(ctx, item) })
		require.Eventually(t, func() bool { return g.Waiting() == i+1 }, time.Second, time.Millisecond)
	}
}

// specs/groupcommit FairTurns and BytesBounded: a batch that cannot take the whole queue takes its items by turns
// of the projects, oldest first within each, and stops before an item that would pass MaxBytes.
func TestGroup_FullBatchTakesTurnsByProject_DUR449(t *testing.T) {
	t.Parallel()
	h := &heldGroup{hold: make(chan struct{})}
	g := NewLimited(h.do, Limits[string]{
		Size: func(s string) int { return len(s) }, MaxBytes: 8,
		Key: func(s string) string { return s[:1] },
	})
	wg := tasks.New(t)
	queueBehind(t, g, wg, "x0", "p1", "p2", "p3", "p4", "q1", "q2")
	close(h.hold)
	wg.Wait()
	assert.Equal(t, [][]string{{"x0"}, {"p1", "q1", "p2", "q2"}, {"p3", "p4"}}, h.got(),
		"p queued first and has more, yet q gets every other place of the full batch")
}

// specs/groupcommit BytesBounded: an item larger than MaxBytes goes alone, and no batch of more than one item
// passes MaxBytes.
func TestGroup_ByteLimit_DUR449(t *testing.T) {
	t.Parallel()
	h := &heldGroup{hold: make(chan struct{})}
	g := NewLimited(h.do, Limits[string]{Size: func(s string) int { return len(s) }, MaxBytes: 4})
	wg := tasks.New(t)
	queueBehind(t, g, wg, "x", "aa", "bb", "cccccc", "d")
	close(h.hold)
	wg.Wait()
	assert.Equal(t, [][]string{{"x"}, {"aa", "bb"}, {"cccccc"}, {"d"}}, h.got())
}

// specs/groupcommit QueueBounded: a call that finds the queue full is answered ErrBusy at once and its item is
// never carried out; the queue takes calls again once it has room.
func TestGroup_FullQueueAnswersBusy_DUR449(t *testing.T) {
	t.Parallel()
	h := &heldGroup{hold: make(chan struct{})}
	g := NewLimited(h.do, Limits[string]{MaxQueue: 2})
	wg := tasks.New(t)
	queueBehind(t, g, wg, "x", "a", "b")
	_, err := g.Add(t.Context(), "c")
	require.ErrorIs(t, err, ErrBusy)
	close(h.hold)
	wg.Wait()
	got, err := g.Add(t.Context(), "d")
	require.NoError(t, err)
	assert.Equal(t, "d", got)
	assert.Equal(t, [][]string{{"x"}, {"a", "b"}, {"d"}}, h.got(), "c was never carried out")
}

// specs/groupcommit LoneGoesAtOnce: the gap follows only a statement of more than one item, and it ends early when
// the leader's context ends.
func TestGroup_GapAfterAGroupOnly_DUR449(t *testing.T) {
	t.Parallel()
	const gap = 300 * time.Millisecond
	h := &heldGroup{hold: make(chan struct{})}
	close(h.hold)
	g := NewLimited(h.do, Limits[string]{Gap: gap})
	ctx := t.Context()

	// Lone calls one after the other never wait.
	start := time.Now()
	for _, item := range []string{"a", "b", "c"} {
		_, err := g.Add(ctx, item)
		require.NoError(t, err)
	}
	assert.Less(t, time.Since(start), gap, "a lone call after a lone statement goes at once")

	// After a statement of two, the next starts no sooner than a gap after it.
	g.mu.Lock()
	g.lastSize, g.lastStart = 2, time.Now()
	g.mu.Unlock()
	begin := time.Now()
	_, err := g.Add(ctx, "d")
	require.NoError(t, err)
	assert.GreaterOrEqual(t, time.Since(begin), gap-10*time.Millisecond, "d waited out the gap")

	// A leader whose context ends stops waiting and runs its statement.
	g.mu.Lock()
	g.lastSize, g.lastStart = 2, time.Now()
	g.mu.Unlock()
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	begin = time.Now()
	out, err := g.Add(short, "e")
	require.NoError(t, err, "the item of a caller that joined is carried out")
	assert.Equal(t, "e", out)
	took := time.Since(begin)
	assert.GreaterOrEqual(t, took, 20*time.Millisecond)
	assert.Less(t, took, gap, "the end of the context ends the gap")
}

// specs/groupcommit: the gap holds a statement of more than one item back by Gap, so the saves that arrive meanwhile
// share it; a queue that holds a full statement ends it.
func TestGroup_GapGathersTheNextBatch_DUR449(t *testing.T) {
	t.Parallel()
	const gap = 200 * time.Millisecond
	h := &heldGroup{hold: make(chan struct{})}
	g := NewLimited(h.do, Limits[string]{Gap: gap, Size: func(s string) int { return len(s) }, MaxBytes: 3})
	wg := tasks.New(t)
	queueBehind(t, g, wg, "x", "a", "b")
	close(h.hold)
	// a and b run as a statement of two; c waits out the gap after it, and d and e join c meanwhile.
	require.Eventually(t, func() bool { return len(h.got()) == 2 }, time.Second, time.Millisecond)
	wg.Go(func() { _, _ = g.Add(t.Context(), "c") })
	require.Eventually(t, func() bool { return g.Waiting() == 1 }, time.Second, time.Millisecond)
	wg.Go(func() { _, _ = g.Add(t.Context(), "d") })
	require.Eventually(t, func() bool { return g.Waiting() == 2 }, time.Second, time.Millisecond)
	wg.Go(func() { _, _ = g.Add(t.Context(), "e") })
	wg.Wait()
	got := h.got()
	assert.Equal(t, [][]string{{"x"}, {"a", "b"}, {"c", "d", "e"}}, got)
	h.mu.Lock()
	apart := h.starts[2].Sub(h.starts[1])
	h.mu.Unlock()
	assert.Less(t, apart, gap, "three bytes fill a statement, which ends the gap")
}

// specs/groupcommit NoStarving: a key over its share of the queue gets ErrBusy while the queue still takes the
// items of other keys, and a key gets its share back as its items leave the queue.
func TestGroup_KeyShareOfTheQueue_DUR449(t *testing.T) {
	t.Parallel()
	h := &heldGroup{hold: make(chan struct{})}
	g := NewLimited(h.do, Limits[string]{MaxQueue: 4, MaxKeyQueue: 2, Key: func(s string) string { return s[:1] }})
	wg := tasks.New(t)
	queueBehind(t, g, wg, "x0", "p1", "p2")
	_, err := g.Add(t.Context(), "p3")
	require.ErrorIs(t, err, ErrBusy, "p holds its share")
	queueBehind2 := func(item string, waiting int) {
		wg.Go(func() { _, _ = g.Add(t.Context(), item) })
		require.Eventually(t, func() bool { return g.Waiting() == waiting }, time.Second, time.Millisecond)
	}
	queueBehind2("q1", 3)
	queueBehind2("q2", 4)
	close(h.hold)
	wg.Wait()
	got, err := g.Add(t.Context(), "p4")
	require.NoError(t, err, "p has its share back once its items left the queue")
	assert.Equal(t, "p4", got)
	assert.Equal(t, [][]string{{"x0"}, {"p1", "p2", "q1", "q2"}, {"p4"}}, h.got(), "p3 was never carried out")
}
