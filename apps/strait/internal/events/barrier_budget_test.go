package events

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// slowBarrier answers every write after a delay, as a Redis that is slow but
// not down does.
type slowBarrier struct {
	delay   time.Duration
	written atomic.Int32
}

func (b *slowBarrier) WriteBarrier(ctx context.Context, _, _ string, _ int64) error {
	select {
	case <-time.After(b.delay):
	case <-ctx.Done():
		return ctx.Err()
	}
	b.written.Add(1)
	return nil
}

// A pass holds its transaction open while its barriers are written. A Redis
// that answers each write inside the per-write timeout, only slowly, must not
// hold the transaction for the sum of them.
func TestDUR321_ABarrierPassHasATimeBudget(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-barrier-budget")

	t.Run("DUR-321 a slow barrier ends the pass's barrier writes once the budget is spent", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		const events = 12
		for i := range events {
			memory.events = append(memory.events,
				barrierEvent(project, "api_key", fmt.Sprintf(`{"key_hash":"k%d","version":3}`, i)))
		}
		barrier := &slowBarrier{delay: 30 * time.Millisecond}
		relay, _ := newTestRelay(t, memory, func(c *Config) {
			c.Barrier = barrier
			c.BarrierPassBudget = 100 * time.Millisecond
		})

		started := time.Now()
		require.NoError(t, relay.Drain(t.Context()))
		took := time.Since(started)

		delivered := 0
		for _, e := range memory.events {
			if memory.published[e.ID] {
				delivered++
			}
		}
		assert.Positive(t, delivered, "the barriers written inside the budget deliver their events")
		assert.Less(t, delivered, events, "the events behind the budget wait for the next pass")
		assert.Less(t, took, 300*time.Millisecond, "the pass does not wait for every barrier")
		assert.Equal(t, int32(delivered), barrier.written.Load())
	})

	t.Run("DUR-321 a barrier inside the budget is unchanged", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		for i := range 5 {
			memory.events = append(memory.events,
				barrierEvent(project, "api_key", fmt.Sprintf(`{"key_hash":"f%d","version":3}`, i)))
		}
		barrier := &slowBarrier{delay: time.Millisecond}
		relay, _ := newTestRelay(t, memory, func(c *Config) { c.Barrier = barrier })

		require.NoError(t, relay.Drain(t.Context()))

		for _, e := range memory.events {
			assert.True(t, memory.published[e.ID])
		}
	})
}
