//go:build integration

package pubsub_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/pubsub"
	"strait/internal/redisadapter"
)

// EVT-353: a full batch of the relay's live updates must outlive a Redis that stalls for longer
// than a request would wait for it. Nothing sends a lost one again.
func TestEVT353_ABackgroundBatchOutlivesAShortRedisStall(t *testing.T) {
	const stall, batchSize = 200 * time.Millisecond, 500
	// Copied, with the setting pubsub.NewRedisClient makes: without it no deadline ends a command.
	opts := *testRedis.Options()
	opts.ContextTimeoutEnabled = true
	client := redis.NewClient(&opts)
	t.Cleanup(func() { _ = client.Close() })
	client.AddHook(redisadapter.New(redisadapter.Config{}))
	pub := pubsub.NewRedisPublisher(client)
	control := redis.NewClient(testRedis.Options())
	t.Cleanup(func() { _ = control.Close() })

	const channel = "test:background-stall"
	sub, err := pub.Subscribe(t.Context(), channel)
	require.NoError(t, err)
	defer sub.Close()
	messages := make([]pubsub.PubSubMessage, batchSize)
	for i := range messages {
		messages[i] = pubsub.PubSubMessage{Channel: channel, Data: []byte(strconv.Itoa(i))}
	}
	// An open connection, so that the stall meets the batch and not a handshake.
	require.NoError(t, pub.Ping(t.Context()))

	pause := func() {
		require.NoError(t, control.Do(t.Context(), "CLIENT", "PAUSE", stall.Milliseconds(), "ALL").Err())
	}
	pause()
	require.Error(t, pub.PublishBatch(t.Context(), messages), "a request does not wait for the stall")
	require.NoError(t, control.Ping(t.Context()).Err())

	pause()
	require.NoError(t, pub.PublishBatch(pubsub.InBackground(t.Context()), messages))

	received := 0
	for received < batchSize {
		select {
		case <-sub.Ch:
			received++
		case <-time.After(5 * time.Second):
			assert.Equal(t, batchSize, received)
			return
		}
	}
}
