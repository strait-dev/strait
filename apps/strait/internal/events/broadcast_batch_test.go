package events

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/cache"
	"strait/internal/pubsub"
	"strait/internal/testutil"
)

// roundTrips counts the waits on Redis to publish: one for a command, one for a
// pipeline. Setting up a connection is not counted.
type roundTrips struct{ n atomic.Int64 }

func (r *roundTrips) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) { return next(ctx, network, addr) }
}

func (r *roundTrips) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		r.count(cmd)
		return next(ctx, cmd)
	}
}

func (r *roundTrips) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		r.count(cmds[0])
		return next(ctx, cmds)
	}
}

func (r *roundTrips) count(first redis.Cmder) {
	if first.Name() == "publish" {
		r.n.Add(1)
	}
}

// The relay holds its transaction while it broadcasts, so the invalidations of a
// pass go to Redis together and not one by one, in the order of their events.
func TestRelayBroadcastsInvalidationsTogether_EVT343(t *testing.T) {
	t.Parallel()
	const events = 64
	client := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = client.Close() })
	trips := &roundTrips{}
	client.AddHook(trips)
	publisher := pubsub.NewRedisPublisher(client)
	t.Cleanup(func() { _ = publisher.Close() })
	bus := cache.NewBus(publisher, cache.BusConfig{})
	heard, err := publisher.Subscribe(t.Context(), bus.Channel())
	require.NoError(t, err)
	t.Cleanup(heard.Close)

	memory := newRelayMemory()
	project := testutil.ID("relay-broadcast-batch")
	for i := range events {
		memory.events = append(memory.events, barrierEvent(project, "job", fmt.Sprintf(`{"id":"job-%d","version":3}`, i)))
	}
	relay, _ := newTestRelay(t, memory, func(c *Config) { c.Cache = bus })

	require.NoError(t, relay.Drain(t.Context()))

	assert.EqualValues(t, 1, trips.n.Load(), "waits on Redis inside the pass's transaction")
	for i := range events {
		var got cache.BusMessage
		require.NoError(t, json.Unmarshal(<-heard.Ch, &got))
		assert.Equal(t, fmt.Sprintf("job-%d", i), got.Key)
		assert.EqualValues(t, 3, got.Version)
		assert.Equal(t, cache.BusActionInvalidate, got.Action)
	}
}
