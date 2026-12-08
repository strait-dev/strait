package cache

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// tripCounter counts what a client sends: one per command and one per pipeline.
type tripCounter struct {
	n atomic.Int64
	// failPipelines makes the next that many pipelines fail without reaching Redis.
	failPipelines atomic.Int64
}

func (c *tripCounter) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) { return next(ctx, network, addr) }
}

func (c *tripCounter) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if !isConnectionSetup(cmd) {
			c.n.Add(1)
		}
		return next(ctx, cmd)
	}
}

func (c *tripCounter) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if len(cmds) > 0 && !isConnectionSetup(cmds[0]) {
			c.n.Add(1)
		}
		if c.failPipelines.Load() > 0 {
			c.failPipelines.Add(-1)
			return errors.New("pipeline refused")
		}
		return next(ctx, cmds)
	}
}

// isConnectionSetup is the handshake go-redis sends when it opens a connection,
// which is not a round trip of the request being measured.
func isConnectionSetup(cmd redis.Cmder) bool {
	switch cmd.Name() {
	case "hello", "client", "select", "auth":
		return true
	}
	return false
}

func newPrefetchTier(tb testing.TB, client *redis.Client, name string) *Tier[string, string] {
	tb.Helper()
	l2 := NewRedisL2[string, string](RedisL2Config[string, string]{Client: client, Namespace: name})
	tier := NewTier[string, string](TierConfig[string, string]{
		Name:           name,
		L2:             l2,
		Consistency:    Strong,
		TTL:            time.Minute,
		DisableL1:      true,
		EnableNegative: true,
	})
	tb.Cleanup(tier.Stop)
	return tier
}

func newCountedClient(tb testing.TB) (*redis.Client, *tripCounter) {
	tb.Helper()
	client := redis.NewClient(&redis.Options{Addr: miniredis.RunT(tb).Addr()})
	tb.Cleanup(func() { _ = client.Close() })
	require.NoError(tb, client.Ping(tb.Context()).Err())
	counter := &tripCounter{}
	client.AddHook(counter)
	return client, counter
}

func failingLoader(tb testing.TB) VersionedLoadFunc[string, string] {
	tb.Helper()
	return func(context.Context, string) (Versioned[string], error) {
		tb.Error("the loader ran for a read the pipeline answered")
		return Versioned[string]{}, nil
	}
}

func TestPrefetch_PipelinedReads(t *testing.T) {
	t.Parallel()

	t.Run("CACHEPF-1 reads of two tiers share one round trip and run no loader", func(t *testing.T) {
		t.Parallel()
		client, trips := newCountedClient(t)
		keys := newPrefetchTier(t, client, "pf_keys")
		quotas := newPrefetchTier(t, client, "pf_quota")
		require.NoError(t, keys.Set(t.Context(), "k1", "key-row", 4))
		require.NoError(t, quotas.Set(t.Context(), "p1", "quota-row", 2))

		before := trips.n.Load()
		pipe := client.Pipeline()
		keyRead := keys.QueueGet(t.Context(), pipe, "k1")
		quotaRead := quotas.QueueGet(t.Context(), pipe, "p1")
		_, err := pipe.Exec(t.Context())
		require.NoError(t, err)

		gotKey, err := keys.GetConsistentVersionedPrefetched(t.Context(), "k1", 0, failingLoader(t), keyRead)
		require.NoError(t, err)
		gotQuota, err := quotas.GetConsistentVersionedPrefetched(t.Context(), "p1", 0, failingLoader(t), quotaRead)
		require.NoError(t, err)

		require.Equal(t, Versioned[string]{Value: "key-row", Version: 4}, gotKey)
		require.Equal(t, Versioned[string]{Value: "quota-row", Version: 2}, gotQuota)
		require.EqualValues(t, 1, trips.n.Load()-before, "both reads and their decode cost one round trip")
	})

	t.Run("CACHEPF-2 a barrier is not served and the loader must meet it", func(t *testing.T) {
		t.Parallel()
		client, _ := newCountedClient(t)
		tier := newPrefetchTier(t, client, "pf_barrier")
		require.NoError(t, tier.Set(t.Context(), "k", "old", 3))
		require.NoError(t, tier.StrongInvalidate(t.Context(), StrongNamespacePolicy{Namespace: "pf_barrier"}, "k", "k", VersionBarrier{Version: 9}, nil))

		pipe := client.Pipeline()
		read := tier.QueueGet(t.Context(), pipe, "k")
		_, err := pipe.Exec(t.Context())
		require.NoError(t, err)

		_, err = tier.GetConsistentVersionedPrefetched(t.Context(), "k", 0, func(context.Context, string) (Versioned[string], error) {
			return Versioned[string]{Value: "stale", Version: 5}, nil
		}, read)
		require.ErrorIs(t, err, ErrStaleVersion, "a load older than the barrier is refused, as without a prefetch")

		got, err := tier.GetConsistentVersionedPrefetched(t.Context(), "k", 0, func(context.Context, string) (Versioned[string], error) {
			return Versioned[string]{Value: "fresh", Version: 9}, nil
		}, read)
		require.NoError(t, err)
		require.Equal(t, Versioned[string]{Value: "fresh", Version: 9}, got)
	})

	t.Run("CACHEPF-3 a miss loads from the source and fills L2", func(t *testing.T) {
		t.Parallel()
		client, _ := newCountedClient(t)
		tier := newPrefetchTier(t, client, "pf_miss")

		pipe := client.Pipeline()
		read := tier.QueueGet(t.Context(), pipe, "k")
		_, err := pipe.Exec(t.Context())
		require.True(t, err == nil || errors.Is(err, redis.Nil), "a missing key is not a fault: %v", err)

		got, err := tier.GetConsistentVersionedPrefetched(t.Context(), "k", 0, func(context.Context, string) (Versioned[string], error) {
			return Versioned[string]{Value: "loaded", Version: 7}, nil
		}, read)
		require.NoError(t, err)
		require.Equal(t, Versioned[string]{Value: "loaded", Version: 7}, got)

		again, err := tier.GetConsistentVersioned(t.Context(), "k", 0, failingLoader(t))
		require.NoError(t, err)
		require.Equal(t, got, again, "the load was written to L2")
	})

	t.Run("CACHEPF-4 a negative entry reads as the zero value without a loader", func(t *testing.T) {
		t.Parallel()
		client, _ := newCountedClient(t)
		tier := newPrefetchTier(t, client, "pf_negative")
		require.NoError(t, tier.Set(t.Context(), "gone", "", 5))

		pipe := client.Pipeline()
		read := tier.QueueGet(t.Context(), pipe, "gone")
		_, err := pipe.Exec(t.Context())
		require.NoError(t, err)

		got, err := tier.GetConsistentVersionedPrefetched(t.Context(), "gone", 0, failingLoader(t), read)
		require.NoError(t, err)
		require.Equal(t, Versioned[string]{Version: 5}, got)
	})

	t.Run("CACHEPF-5 an entry below the caller's minimum version is not served", func(t *testing.T) {
		t.Parallel()
		client, _ := newCountedClient(t)
		tier := newPrefetchTier(t, client, "pf_min")
		require.NoError(t, tier.Set(t.Context(), "k", "v3", 3))

		pipe := client.Pipeline()
		read := tier.QueueGet(t.Context(), pipe, "k")
		_, err := pipe.Exec(t.Context())
		require.NoError(t, err)

		got, err := tier.GetConsistentVersionedPrefetched(t.Context(), "k", 6, func(context.Context, string) (Versioned[string], error) {
			return Versioned[string]{Value: "v6", Version: 6}, nil
		}, read)
		require.NoError(t, err)
		require.Equal(t, "v6", got.Value)
	})

	t.Run("CACHEPF-6 a floor this process holds is honoured", func(t *testing.T) {
		t.Parallel()
		client, _ := newCountedClient(t)
		tier := newPrefetchTier(t, client, "pf_floor")
		require.NoError(t, tier.Set(t.Context(), "k", "v3", 3))
		tier.floors.raise("k", 8, time.Minute)

		pipe := client.Pipeline()
		read := tier.QueueGet(t.Context(), pipe, "k")
		_, err := pipe.Exec(t.Context())
		require.NoError(t, err)

		got, err := tier.GetConsistentVersionedPrefetched(t.Context(), "k", 0, func(context.Context, string) (Versioned[string], error) {
			return Versioned[string]{Value: "v8", Version: 8}, nil
		}, read)
		require.NoError(t, err)
		require.Equal(t, "v8", got.Value)
	})

	t.Run("CACHEPF-7 a read queued for another key or tier is not used", func(t *testing.T) {
		t.Parallel()
		client, _ := newCountedClient(t)
		tier := newPrefetchTier(t, client, "pf_other")
		other := newPrefetchTier(t, client, "pf_other_tier")
		require.NoError(t, tier.Set(t.Context(), "a", "row-a", 1))
		require.NoError(t, tier.Set(t.Context(), "b", "row-b", 1))
		require.NoError(t, other.Set(t.Context(), "a", "other-tier", 1))

		pipe := client.Pipeline()
		readA := tier.QueueGet(t.Context(), pipe, "a")
		readOtherTier := other.QueueGet(t.Context(), pipe, "a")
		_, err := pipe.Exec(t.Context())
		require.NoError(t, err)

		got, err := tier.GetConsistentVersionedPrefetched(t.Context(), "b", 0, failingLoader(t), readA)
		require.NoError(t, err)
		require.Equal(t, "row-b", got.Value, "a read of key a never answers key b")

		got, err = tier.GetConsistentVersionedPrefetched(t.Context(), "a", 0, failingLoader(t), readOtherTier)
		require.NoError(t, err)
		require.Equal(t, "row-a", got.Value, "a read of another tier never answers this one")
	})

	t.Run("CACHEPF-8 a pipeline that failed leaves the normal read to answer", func(t *testing.T) {
		t.Parallel()
		client, trips := newCountedClient(t)
		tier := newPrefetchTier(t, client, "pf_failed")
		require.NoError(t, tier.Set(t.Context(), "k", "row", 2))

		trips.failPipelines.Store(1)
		pipe := client.Pipeline()
		read := tier.QueueGet(t.Context(), pipe, "k")
		_, err := pipe.Exec(t.Context())
		require.Error(t, err)

		got, err := tier.GetConsistentVersionedPrefetched(t.Context(), "k", 0, failingLoader(t), read)
		require.NoError(t, err)
		require.Equal(t, Versioned[string]{Value: "row", Version: 2}, got)
	})

	t.Run("CACHEPF-9 no L2 queues nothing and the read is the ordinary one", func(t *testing.T) {
		t.Parallel()
		client, _ := newCountedClient(t)
		local := NewTier[string, string](TierConfig[string, string]{Name: "pf_local", Consistency: Strong, TTL: time.Minute, DisableL2: true})
		t.Cleanup(local.Stop)

		pipe := client.Pipeline()
		require.Nil(t, local.QueueGet(t.Context(), pipe, "k"))
		require.Zero(t, pipe.Len())

		got, err := local.GetConsistentVersionedPrefetched(t.Context(), "k", 0, func(context.Context, string) (Versioned[string], error) {
			return Versioned[string]{Value: "loaded", Version: 1}, nil
		}, nil)
		require.NoError(t, err)
		require.Equal(t, "loaded", got.Value)
	})
}
