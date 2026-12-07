package cache

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"strait/internal/pubsub"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// outageBusPublisher refuses or ends subscriptions the way Redis does while it
// is unreachable, then delivers once the outage is over.
type outageBusPublisher struct {
	*memoryBusPublisher

	mu      sync.Mutex
	refuse  int  // subscribe calls still to refuse
	silent  bool // refuse with a closed subscription and a nil error
	attempt int
}

func (p *outageBusPublisher) Subscribe(ctx context.Context, channel string) (*pubsub.Subscription, error) {
	p.mu.Lock()
	p.attempt++
	refused := p.refuse > 0
	if refused {
		p.refuse--
	}
	p.mu.Unlock()

	switch {
	case !refused:
		return p.memoryBusPublisher.Subscribe(ctx, channel)
	case p.silent:
		ch := make(chan []byte)
		close(ch)
		return pubsub.NewSubscription(ch, func() {}), nil
	default:
		return nil, errors.New("dial tcp: connect: connection refused")
	}
}

// TestEVT260_CacheBusResubscribesAfterAnOutage covers the two ways a node used
// to lose cross-node invalidation until restart.
func TestEVT260_CacheBusResubscribesAfterAnOutage(t *testing.T) {
	t.Parallel()

	for name, silent := range map[string]bool{
		"subscribe returns an error":              false,
		"subscribe returns a closed subscription": true,
	} {
		t.Run("EVT-260 "+name, func(t *testing.T) {
			t.Parallel()

			publisher := &outageBusPublisher{memoryBusPublisher: newMemoryBusPublisher(), refuse: 2, silent: silent}
			registry := NewRegistry(RegistryConfig{Origin: "node-b"})
			invalidated := make(chan string, 8)
			registry.Register("jobs", NamespaceHandlerFuncs{
				Invalidate: func(_ context.Context, key string, _ int64) { invalidated <- key },
			})
			bus := NewBus(publisher, BusConfig{Origin: "node-b"})

			ctx, cancel := context.WithCancel(t.Context())
			var wg conc.WaitGroup
			wg.Go(func() { assert.NoError(t, bus.Run(ctx, registry)) })
			t.Cleanup(func() {
				cancel()
				wg.Wait()
			})

			require.Eventually(t, func() bool {
				return publisher.subscriberCount(bus.Channel()) == 1
			}, 5*time.Second, 10*time.Millisecond, "the bus never subscribed again")

			other := NewBus(publisher, BusConfig{Origin: "node-a"})
			require.NoError(t, other.PublishInvalidate(ctx, "jobs", "job-1", 2))
			select {
			case key := <-invalidated:
				assert.Equal(t, "job-1", key)
			case <-time.After(5 * time.Second):
				t.Fatal("invalidation after the outage did not arrive")
			}
		})
	}
}
