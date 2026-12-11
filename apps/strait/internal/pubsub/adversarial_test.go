package pubsub

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 1. Message ordering violations (via Subscription channel semantics)

func TestSubscription_MessageOrdering_FIFO(t *testing.T) {
	t.Parallel()

	ch := make(chan []byte, 100)
	_, cancel := context.WithCancel(context.Background())
	defer cancel()

	sub := NewSubscription(ch, cancel)

	// Push messages in order.
	const count = 100
	for i := range count {
		ch <- fmt.Appendf(nil, "msg-%03d", i)
	}

	// Read them back and verify ordering.
	for i := range count {
		msg := <-sub.Ch
		expected := fmt.Sprintf("msg-%03d", i)
		require.Equal(t,
			expected,
			string(msg))
	}
}

func TestSubscription_MessageOrdering_UnderConcurrentWrites(t *testing.T) {
	t.Parallel()

	ch := make(chan []byte, 1000)
	_, cancel := context.WithCancel(context.Background())
	defer cancel()

	sub := NewSubscription(ch, cancel)

	// Multiple producers write to the channel concurrently.
	const producers = 10
	const perProducer = 100
	var wg conc.WaitGroup

	for p := range producers {
		wg.Go(func() {
			for i := range perProducer {
				ch <- fmt.Appendf(nil, "p%d-msg-%03d", p, i)
			}
		})
	}

	// Read all messages concurrently.
	received := make(map[string]bool)
	var mu sync.Mutex
	var readerWg conc.WaitGroup
	readerWg.Go(func() {
		for range producers * perProducer {
			msg := <-sub.Ch
			mu.Lock()
			received[string(msg)] = true
			mu.Unlock()
		}
	})

	wg.Wait()
	readerWg.Wait()

	mu.Lock()
	defer mu.Unlock()
	assert.Len(t, received,
		producers*
			perProducer,
	)

	// Verify all messages arrived (no duplicates or losses).
}

// 2. Subscriber crash/disconnect during message processing

func TestSubscription_CloseWhileWriting_EVT211(t *testing.T) {
	t.Parallel()

	ch := make(chan []byte, 10)
	_, cancel := context.WithCancel(context.Background())
	sub := NewSubscription(ch, cancel)

	// Write some messages.
	for i := range 5 {
		ch <- fmt.Appendf(nil, "msg-%d", i)
	}

	// Close while messages are buffered -- must not panic.
	sub.Close()

	// Drain buffered messages via non-blocking reads.
	drained := 0
	for {
		select {
		case _, ok := <-sub.Ch:
			if !ok {
				// Channel was closed.
				goto done
			}
			drained++
		default:
			goto done
		}
	}
done:
	assert.LessOrEqual(t, drained, 5)
}

func TestSubscription_MultipleCloseNoPanic(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	_ = ctx
	ch := make(chan []byte)
	sub := NewSubscription(ch, cancel)

	// Close from multiple goroutines concurrently.
	var wg conc.WaitGroup
	for range 50 {
		wg.Go(func() {
			sub.Close()
		})
	}
	wg.Wait()
}

// 3. Channel buffer overflow

func TestSubscription_BufferOverflow_DoesNotBlock(t *testing.T) {
	t.Parallel()

	// Create a small-buffered channel to simulate overflow.
	ch := make(chan []byte, 2)
	_, cancel := context.WithCancel(context.Background())
	defer cancel()

	sub := NewSubscription(ch, cancel)

	// Fill the buffer.
	ch <- []byte("msg-1")
	ch <- []byte("msg-2")

	// The channel is now full. Writing should block, but reading should work.
	// Verify we can read from the subscription without deadlock.
	msg := <-sub.Ch
	assert.Equal(t,
		"msg-1", string(msg))

	msg = <-sub.Ch
	assert.Equal(t,
		"msg-2", string(msg))
}

func TestSubscription_ZeroBufferChannel(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()

	ch := make(chan []byte) // Unbuffered channel.
	_, cancel := context.WithCancel(context.Background())
	defer cancel()

	sub := NewSubscription(ch, cancel)
	concWG.

		// Write and read must synchronize.
		Go(func() {
			ch <- []byte("sync-msg")
		})

	msg := <-sub.Ch
	assert.Equal(t,
		"sync-msg",
		string(msg))
}

// RedisPublisher unit tests (without actual Redis)

func TestRedisPublisher_PublishBatch_NilMessages(t *testing.T) {
	t.Parallel()

	rp := &RedisPublisher{client: nil}
	err := rp.PublishBatch(context.Background(), nil)
	require.NoError(
		t, err)
}

func TestNewSubscription_NilCancel(t *testing.T) {
	t.Parallel()

	// NewSubscription with a cancel func that does nothing should be safe.
	ch := make(chan []byte)
	sub := NewSubscription(ch, func() {})
	assert.Equal(t, (<-chan []byte)(ch), sub.Ch) //nolint:gocritic // the parentheses make the conversion

	// Close should not panic.
	sub.Close()
}
