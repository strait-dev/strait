package cache

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/pubsub"
)

// gapBusPublisher hands out one subscription whose gap signals the test fires.
type gapBusPublisher struct {
	*memoryBusPublisher

	ch          chan []byte
	reconnected chan struct{}
	overflowed  chan struct{}
	subscribed  chan struct{}
}

func (p *gapBusPublisher) Subscribe(context.Context, string) (*pubsub.Subscription, error) {
	defer close(p.subscribed)
	return pubsub.NewSubscriptionWithGaps(p.ch, p.reconnected, p.overflowed, func() {}), nil
}

func localTier() *Tier[string, string] {
	return NewTier[string, string](TierConfig[string, string]{Name: "jobs", TTL: time.Hour})
}

func loadCounting(loads *atomic.Int64) LoadFunc[string, string] {
	return func(context.Context, string) (string, error) {
		loads.Add(1)
		return "value", nil
	}
}

func TestEVT264_AGapInTheBusFlushesLocalCaches(t *testing.T) {
	t.Parallel()

	for name, signal := range map[string]func(*gapBusPublisher){
		"EVT-264 a resubscribed connection": func(p *gapBusPublisher) { p.reconnected <- struct{}{} },
		"EVT-264 an overflowed subscriber":  func(p *gapBusPublisher) { p.overflowed <- struct{}{} },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			publisher := &gapBusPublisher{
				memoryBusPublisher: newMemoryBusPublisher(),
				ch:                 make(chan []byte, 8),
				reconnected:        make(chan struct{}, 1),
				overflowed:         make(chan struct{}, 1),
				subscribed:         make(chan struct{}),
			}
			tier := localTier()
			t.Cleanup(tier.Stop)
			registry := NewRegistry(RegistryConfig{Origin: "node-b"})
			registry.Register("jobs", StringTierHandler[string]{Tier: tier})
			bus := NewBus(publisher, BusConfig{Origin: "node-b"})
			ctx, cancel := context.WithCancel(t.Context())
			var wg conc.WaitGroup
			wg.Go(func() { assert.NoError(t, bus.Run(ctx, registry)) })
			t.Cleanup(func() {
				cancel()
				wg.Wait()
			})
			<-publisher.subscribed

			var loads atomic.Int64
			// The flush on subscribing has to be over before the entry it
			// should keep is loaded.
			require.Eventually(t, func() bool {
				_, err := tier.Get(ctx, "job-1", loadCounting(&loads))
				require.NoError(t, err)
				_, present := tier.GetIfPresent("job-1")
				return present
			}, time.Second, 5*time.Millisecond)

			signal(publisher)

			require.Eventually(t, func() bool {
				_, present := tier.GetIfPresent("job-1")
				return !present
			}, time.Second, 5*time.Millisecond, "the entry survived the gap")
		})
	}
}

func TestEVT264_ALoadThatSpansAFlushIsNotKept(t *testing.T) {
	t.Parallel()
	registry := NewRegistry(RegistryConfig{})

	loads := map[string]func(context.Context, *Tier[string, string], LoadFunc[string, string]) (string, error){
		"EVT-264 a plain load": func(ctx context.Context, tier *Tier[string, string], load LoadFunc[string, string]) (string, error) {
			return tier.Get(ctx, "job-1", load)
		},
		"EVT-264 a versioned load": func(ctx context.Context, tier *Tier[string, string], load LoadFunc[string, string]) (string, error) {
			loaded, err := tier.GetConsistentVersioned(ctx, "job-1", 0, func(ctx context.Context, key string) (Versioned[string], error) {
				value, err := load(ctx, key)
				return Versioned[string]{Value: value, Version: 1}, err
			})
			return loaded.Value, err
		},
	}
	for name, get := range loads {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			tier := localTier()
			t.Cleanup(tier.Stop)
			registry.Register(name, StringTierHandler[string]{Tier: tier})

			value, err := get(t.Context(), tier, func(context.Context, string) (string, error) {
				// The source is read; the change that follows is missed.
				registry.FlushLocal()
				return "stale", nil
			})

			require.NoError(t, err)
			assert.Equal(t, "stale", value)
			_, present := tier.GetIfPresent("job-1")
			assert.False(t, present, "a value read before the flush was cached after it")
		})
	}
}

// flushingL2 answers a read and flushes before the reader can store it.
type flushingL2 struct {
	*scriptedL2[string, string]

	flush func()
}

func (l *flushingL2) Get(ctx context.Context, key string) (cacheEntry[string], error) {
	entry, err := l.scriptedL2.Get(ctx, key)
	l.flush()
	return entry, err
}

func TestEVT264_ASharedCacheReadThatSpansAFlushIsNotKept(t *testing.T) {
	t.Parallel()
	registry := NewRegistry(RegistryConfig{})
	tier := NewTier[string, string](TierConfig[string, string]{
		Name: "jobs",
		TTL:  time.Hour,
		L2: &flushingL2{
			scriptedL2: &scriptedL2[string, string]{getEntries: []cacheEntry[string]{{Value: "stale", Version: 1}}},
			flush:      registry.FlushLocal,
		},
	})
	t.Cleanup(tier.Stop)
	registry.Register("jobs", StringTierHandler[string]{Tier: tier})

	value, err := tier.GetConsistent(t.Context(), "job-1", 0, nil)

	require.NoError(t, err)
	assert.Equal(t, "stale", value)
	_, present := tier.GetIfPresent("job-1")
	assert.False(t, present, "a value read before the flush was cached after it")
}
