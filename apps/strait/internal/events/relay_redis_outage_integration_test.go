//go:build integration

package events_test

import (
	"testing"
	"time"

	"strait/internal/events"
	"strait/internal/pubsub"
	"strait/internal/redisadapter"
	"strait/internal/testutil/netfault"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The relay holds its transaction while it publishes, so an unreachable Redis
// has to cost it a bounded wait and nothing else.
func TestIntegration_EVT269_RelayPassSurvivesAnUnreachableRedis_EVT207(t *testing.T) {
	proxy, err := netfault.New(eventsRedis.Options().Addr)
	require.NoError(t, err)
	t.Cleanup(proxy.Close)
	// The client and hook the server builds.
	client, err := pubsub.NewRedisClient("redis://"+proxy.Addr(), "", nil, pubsub.RedisPoolOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	client.AddHook(redisadapter.New(redisadapter.Config{}))
	publisher := pubsub.NewRedisPublisher(client)
	t.Cleanup(func() { _ = publisher.Close() })

	for name, fault := range map[string]func(){"refused": proxy.Refuse, "silent": proxy.Blackhole} {
		t.Run("EVT-269 a pass commits while Redis is "+name, func(t *testing.T) {
			proxy.Heal()
			require.Eventually(t, func() bool { return client.Ping(t.Context()).Err() == nil }, time.Minute, 50*time.Millisecond)
			f := newOutboxFixture(t)
			f.addDeliveryTargets(t, f.project)
			relay, _ := f.relay(t, func(c *events.Config) { c.Realtime = publisher })
			f.finishedRun(t, f.job)
			fault()
			defer proxy.Heal()

			started := time.Now()
			require.NoError(t, relay.Drain(f.ctx))

			assert.Less(t, time.Since(started), 5*time.Second)
			assert.Zero(t, f.pending(t))
			assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM webhook_deliveries WHERE project_id = $1`, f.project))
			assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM notification_deliveries WHERE project_id = $1`, f.project))
		})
	}
}
