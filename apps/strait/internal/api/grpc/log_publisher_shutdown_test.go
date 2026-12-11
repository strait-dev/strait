//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package grpc

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/pubsub"
)

// stalledPublisher answers no publish until its context ends, as a Redis that
// accepts the connection and then goes quiet.
type stalledPublisher struct {
	calls   atomic.Int32
	entered chan struct{}
	once    sync.Once
	panics  atomic.Bool
}

func (s *stalledPublisher) Publish(ctx context.Context, channel string, data []byte) error {
	return s.PublishBatch(ctx, []pubsub.PubSubMessage{{Channel: channel, Data: data}})
}

func (s *stalledPublisher) PublishBatch(ctx context.Context, _ []pubsub.PubSubMessage) error {
	s.calls.Add(1)
	if s.entered != nil {
		s.once.Do(func() { close(s.entered) })
	}
	if s.panics.Load() {
		panic("redis adapter bug")
	}
	<-ctx.Done()
	return ctx.Err()
}

func (s *stalledPublisher) Subscribe(context.Context, string) (*pubsub.Subscription, error) {
	return nil, nil
}

func (s *stalledPublisher) Close() error { return nil }

func TestDUR322_LogPublisherShutdownIsBounded(t *testing.T) {
	t.Parallel()

	t.Run("DUR-322 a stalled Redis does not hold the node's shutdown for every queued batch", func(t *testing.T) {
		t.Parallel()
		pub := &stalledPublisher{entered: make(chan struct{})}
		p := newLogPublisher(pub, 4096)
		p.publishTimeout = 100 * time.Millisecond
		p.shutdownBudget = 150 * time.Millisecond

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var wg conc.WaitGroup
		wg.Go(func() { p.run(ctx) })

		// Ten batches of lines wait behind a Redis that never answers.
		for i := range 2560 {
			p.enqueue(context.Background(), logMessage(i))
		}
		select {
		case <-pub.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("the publisher never reached Redis")
		}

		cancel()
		started := time.Now()
		wg.Wait()

		assert.Less(t, time.Since(started), 600*time.Millisecond,
			"shutdown waits for one budget, not one timeout per queued batch")
		assert.Zero(t, p.pending.Load(), "every line left unpublished is accounted for")
	})

	t.Run("DUR-322 a line enqueued after the publisher stopped is dropped, not kept", func(t *testing.T) {
		t.Parallel()
		p := newLogPublisher(&batchRecorder{}, 16)
		stop := runLogPublisher(p)
		stop()

		assert.False(t, p.enqueue(context.Background(), logMessage(1)))
		assert.Zero(t, p.pending.Load())
	})

	t.Run("DUR-322 a publish that panics costs its batch and not the publisher", func(t *testing.T) {
		t.Parallel()
		pub := &stalledPublisher{}
		pub.panics.Store(true)
		p := newLogPublisher(pub, 64)
		p.publishTimeout = 20 * time.Millisecond
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var wg conc.WaitGroup
		wg.Go(func() { p.run(ctx) })

		p.enqueue(context.Background(), logMessage(1))
		require.Eventually(t, func() bool { return pub.calls.Load() >= 1 }, 5*time.Second, time.Millisecond)

		// The loop is still there for the next line, and a result's drain returns.
		pub.panics.Store(false)
		p.enqueue(context.Background(), logMessage(2))
		require.Eventually(t, func() bool { return pub.calls.Load() >= 2 }, 5*time.Second, time.Millisecond)

		cancel()
		assert.Nil(t, wg.WaitAndRecover(), "the panic stayed inside the publisher")
	})
}
