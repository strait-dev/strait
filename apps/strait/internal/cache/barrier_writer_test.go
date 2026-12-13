package cache

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/redisadapter"
	"strait/internal/testutil/netfault"
)

func barrierRedis(t *testing.T) (*redis.Client, *netfault.Proxy) {
	t.Helper()
	proxy, err := netfault.New(miniredis.RunT(t).Addr())
	require.NoError(t, err)
	t.Cleanup(proxy.Close)
	client := redis.NewClient(&redis.Options{Addr: proxy.Addr(), MaxRetries: -1})
	client.AddHook(redisadapter.New(redisadapter.Config{}))
	t.Cleanup(func() { _ = client.Close() })
	return client, proxy
}

// FAILOPEN-BARRIER-8: a barrier the relay writes is refused by a tier that
// reads the same L2, and an outage is reported, not swallowed.
func TestBarrierWriter(t *testing.T) {
	t.Parallel()
	const namespace = "permission"

	newTier := func(t *testing.T, client *redis.Client) *Tier[string, string] {
		t.Helper()
		return NewTier[string, string](TierConfig[string, string]{
			Name:      "barrier_writer_" + t.Name(),
			L2:        NewRedisL2[string, string](RedisL2Config[string, string]{Client: client, Namespace: namespace}),
			DisableL1: true,
			TTL:       time.Minute,
		})
	}

	t.Run("FAILOPEN-BARRIER-8 a tier refuses the entry the barrier replaced", func(t *testing.T) {
		t.Parallel()
		client, _ := barrierRedis(t)
		tier := newTier(t, client)
		ctx := context.Background()

		require.NoError(t, tier.Set(ctx, "p\x00u", "admin", 3))
		got, err := tier.GetConsistent(ctx, "p\x00u", 0, func(context.Context, string) (string, error) { return "from-db", nil })
		require.NoError(t, err)
		require.Equal(t, "admin", got)

		writer := NewBarrierWriter(client, map[string]time.Duration{namespace: 2 * time.Minute})
		require.NoError(t, writer.WriteBarrier(ctx, namespace, "p\x00u", 4))

		got, err = tier.GetConsistent(ctx, "p\x00u", 0, func(context.Context, string) (string, error) { return "from-db", nil })
		require.NoError(t, err)
		assert.Equal(t, "from-db", got, "the removed permission is not served")
	})

	t.Run("FAILOPEN-BARRIER-9 writing it twice, or after a newer entry, is not an error", func(t *testing.T) {
		t.Parallel()
		client, _ := barrierRedis(t)
		tier := newTier(t, client)
		ctx := context.Background()
		writer := NewBarrierWriter(client, map[string]time.Duration{namespace: time.Minute})

		require.NoError(t, writer.WriteBarrier(ctx, namespace, "k", 5))
		require.NoError(t, writer.WriteBarrier(ctx, namespace, "k", 5))
		require.NoError(t, writer.WriteBarrier(ctx, namespace, "k", 4), "an older barrier loses and that is fine")
		require.NoError(t, tier.Set(ctx, "k2", "v", 9))
		require.NoError(t, writer.WriteBarrier(ctx, namespace, "k2", 7), "a newer entry already covers the change")
	})

	t.Run("FAILOPEN-BARRIER-10 an unreachable Redis is an error", func(t *testing.T) {
		t.Parallel()
		client, proxy := barrierRedis(t)
		writer := NewBarrierWriter(client, map[string]time.Duration{namespace: time.Minute})
		proxy.Refuse()

		require.Error(t, writer.WriteBarrier(context.Background(), namespace, "k", 1))
		proxy.Heal()
		require.Eventually(t, func() bool {
			return writer.WriteBarrier(context.Background(), namespace, "k", 1) == nil
		}, 10*time.Second, 50*time.Millisecond)
	})

	t.Run("FAILOPEN-BARRIER-11 a namespace it does not hold is skipped", func(t *testing.T) {
		t.Parallel()
		client, _ := barrierRedis(t)
		writer := NewBarrierWriter(client, map[string]time.Duration{namespace: time.Minute})
		require.NoError(t, writer.WriteBarrier(context.Background(), "quota", "k", 1))
		var none *BarrierWriter
		require.NoError(t, none.WriteBarrier(context.Background(), namespace, "k", 1))
	})
}
