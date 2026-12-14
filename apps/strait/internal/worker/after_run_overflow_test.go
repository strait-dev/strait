package worker

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRUNS400_AfterRunQueueIsBounded pins the memory bound on post-run work:
// work beyond the worker slots and the queue is refused instead of growing
// without limit, and the accepted work still drains when the gate opens.
func TestRUNS400_AfterRunQueueIsBounded(t *testing.T) {
	t.Parallel()
	var work afterRunWork
	gate := make(chan struct{})
	started := make(chan struct{}, afterRunLimit)
	var done atomic.Int64
	queueTask := func() {
		<-gate
		done.Add(1)
	}
	for range afterRunLimit {
		require.True(t, work.Go(t.Context(), "test", func() {
			started <- struct{}{}
			queueTask()
		}))
	}
	for range afterRunLimit {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("worker did not start")
		}
	}
	accepted := afterRunLimit
	for range afterRunQueueLimit {
		require.True(t, work.Go(t.Context(), "test", queueTask))
		accepted++
	}
	for range 10 {
		assert.False(t, work.Go(t.Context(), "test", queueTask))
	}
	close(gate)
	require.NoError(t, work.Wait(t.Context()))
	assert.Equal(t, int64(accepted), done.Load())
}
