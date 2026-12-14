package pubsub

import (
	"context"
	"fmt"
	"path"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil/netfault"
)

const testHealthInterval = 100 * time.Millisecond

type muxFixture struct {
	server    *miniredis.Miniredis
	proxy     *netfault.Proxy
	publisher *RedisPublisher
	// sender publishes around the proxy, as another node would.
	sender *redis.Client
}

func newMuxFixture(t *testing.T) *muxFixture {
	t.Helper()
	server := miniredis.RunT(t)
	proxy, err := netfault.New(server.Addr())
	require.NoError(t, err)
	t.Cleanup(proxy.Close)

	client, err := NewRedisClient("redis://"+proxy.Addr(), "", nil, RedisPoolOptions{})
	require.NoError(t, err)
	publisher := NewRedisPublisher(client, WithHealthInterval(testHealthInterval))
	t.Cleanup(func() { _ = publisher.Close() })

	sender := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = sender.Close() })
	return &muxFixture{server: server, proxy: proxy, publisher: publisher, sender: sender}
}

func (f *muxFixture) subscribe(t *testing.T, channel string) *Subscription {
	t.Helper()
	sub, err := f.publisher.Subscribe(t.Context(), channel)
	require.NoError(t, err)
	t.Cleanup(sub.Close)
	return sub
}

func (f *muxFixture) publish(t *testing.T, channel, data string) {
	t.Helper()
	require.NoError(t, f.sender.Publish(t.Context(), channel, data).Err())
}

func receive(t *testing.T, sub *Subscription) string {
	t.Helper()
	select {
	case data, ok := <-sub.Ch:
		require.True(t, ok, "subscription closed")
		return string(data)
	case <-time.After(2 * time.Second):
		t.Fatal("no message")
		return ""
	}
}

func waitSignal(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(5 * time.Second):
		t.Fatal(what)
	}
}

func TestEVT261_SubscriptionsShareTheNodesConnections(t *testing.T) {
	t.Parallel()

	t.Run("EVT-261 a thousand subscriptions use two connections", func(t *testing.T) {
		t.Parallel()
		f := newMuxFixture(t)
		for i := range 500 {
			f.subscribe(t, "run:"+strconv.Itoa(i))
			f.subscribe(t, "apikey:revoked:"+strconv.Itoa(i))
		}

		// One for control channels, one for data, plus the test's sender.
		f.publish(t, "run:0", "x")
		assert.LessOrEqual(t, f.server.CurrentConnectionCount(), 3)
	})

	t.Run("EVT-261 a subscriber gets its channel and no other", func(t *testing.T) {
		t.Parallel()
		f := newMuxFixture(t)
		first := f.subscribe(t, "run:1")
		second := f.subscribe(t, "run:2")
		alsoFirst := f.subscribe(t, "run:1")

		f.publish(t, "run:2", "two")
		f.publish(t, "run:1", "one")

		assert.Equal(t, "one", receive(t, first))
		assert.Equal(t, "one", receive(t, alsoFirst))
		assert.Equal(t, "two", receive(t, second))
		assert.Empty(t, first.Ch)
	})

	t.Run("EVT-261 a channel outside the patterns is still delivered", func(t *testing.T) {
		t.Parallel()
		f := newMuxFixture(t)
		sub := f.subscribe(t, "something-else")

		f.publish(t, "something-else", "x")

		assert.Equal(t, "x", receive(t, sub))
	})

	t.Run("EVT-261 every channel the server publishes matches exactly one pattern", func(t *testing.T) {
		t.Parallel()
		channels := []string{
			"run:r", "run_stream:r", "worker:log:r", "event_trigger:t", "workflow-run:r", "workflow:w:runs",
			"apikey:revoked:k", "apikey:expires:k", "worker:disconnect:p:w", "worker:disconnect_ack:p:w",
			"strait:cachebus:v1",
			domain.RealtimeChannel("p", "job_runs"),
			domain.RealtimeChannel("p", "workflow_runs"),
			domain.RealtimeChannel("p", "event_triggers"),
		}
		for _, channel := range channels {
			matches := 0
			for _, pattern := range append(append([]string(nil), controlPatterns...), dataPatterns...) {
				ok, err := path.Match(pattern, channel)
				require.NoError(t, err)
				if ok {
					matches++
				}
			}
			assert.Equal(t, 1, matches, "channel %s", channel)
		}
	})
}

func TestEVT262_ASlowSubscriberLosesTheOldestMessages(t *testing.T) {
	t.Parallel()
	f := newMuxFixture(t)
	slow := f.subscribe(t, "run:slow")
	marker := f.subscribe(t, "run:marker")

	for i := range ringSize + 10 {
		f.publish(t, "run:slow", strconv.Itoa(i))
	}
	// The connection delivers in order, so the marker arrives after them all.
	f.publish(t, "run:marker", "done")
	require.Equal(t, "done", receive(t, marker))

	waitSignal(t, slow.Overflowed(), "no overflow signal")
	assert.Equal(t, "10", receive(t, slow))
	assert.Len(t, slow.Ch, ringSize-1)
}

func TestEVT263_ASubscriptionOutlivesItsConnection(t *testing.T) {
	t.Parallel()

	for name, fault := range map[string]func(*netfault.Proxy){
		"EVT-263 a closed connection is resubscribed":     (*netfault.Proxy).Refuse,
		"EVT-263 a silent connection is noticed and left": (*netfault.Proxy).Blackhole,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newMuxFixture(t)
			sub := f.subscribe(t, "run:1")

			fault(f.proxy)
			// Noticed while the fault lasts: a new subscriber is not told it
			// is listening on a dead connection.
			require.Eventually(t, func() bool {
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
				defer cancel()
				other, err := f.publisher.Subscribe(ctx, "run:2")
				if err == nil {
					other.Close()
				}
				return err != nil
			}, 10*testHealthInterval, 10*time.Millisecond)
			f.proxy.Heal()

			waitSignal(t, sub.Reconnected(), "the subscriber was not told of the gap")
			f.publish(t, "run:1", "after")
			assert.Equal(t, "after", receive(t, sub))
		})
	}

	t.Run("EVT-263 subscribing fails while Redis is away", func(t *testing.T) {
		t.Parallel()
		f := newMuxFixture(t)
		f.proxy.Refuse()

		start := time.Now()
		sub, err := f.publisher.Subscribe(t.Context(), "run:1")

		require.Error(t, err)
		assert.Nil(t, sub)
		assert.Less(t, time.Since(start), 5*time.Second)
	})
}

func TestEVT261_ClosingEndsSubscriptions(t *testing.T) {
	t.Parallel()
	closed := func(t *testing.T, sub *Subscription) {
		t.Helper()
		require.Eventually(t, func() bool {
			select {
			case _, ok := <-sub.Ch:
				return !ok
			default:
				return false
			}
		}, 2*time.Second, 5*time.Millisecond)
	}

	t.Run("EVT-261 closing a subscription closes its channel", func(t *testing.T) {
		t.Parallel()
		f := newMuxFixture(t)
		sub := f.subscribe(t, "run:1")
		sub.Close()
		sub.Close()
		closed(t, sub)
	})

	t.Run("EVT-261 cancelling the context closes the channel", func(t *testing.T) {
		t.Parallel()
		f := newMuxFixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		sub, err := f.publisher.Subscribe(ctx, "run:1")
		require.NoError(t, err)
		cancel()
		closed(t, sub)
	})

	t.Run("EVT-261 closing the publisher closes every subscription", func(t *testing.T) {
		t.Parallel()
		f := newMuxFixture(t)
		subs := make([]*Subscription, 0, 4)
		for i := range 4 {
			subs = append(subs, f.subscribe(t, fmt.Sprintf("other-%d", i)))
		}
		require.NoError(t, f.publisher.Close())
		for _, sub := range subs {
			closed(t, sub)
		}
		_, err := f.publisher.Subscribe(t.Context(), "run:1")
		require.Error(t, err)
	})
}

func TestRingCapacityByChannelFamily(t *testing.T) {
	t.Parallel()
	assert.Equal(t, controlRingSize, ringCapacity("apikey:revoked:key-1"))
	assert.Equal(t, controlRingSize, ringCapacity("worker:disconnect:proj-1:worker-1"))
	assert.Equal(t, ringSize, ringCapacity("strait:cachebus:v1"))
	assert.Equal(t, ringSize, ringCapacity("run:run-1"))
}
