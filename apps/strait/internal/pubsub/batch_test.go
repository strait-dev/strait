package pubsub

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRedisPublisher_PublishBatch_Empty(t *testing.T) {
	t.Parallel()
	// PublishBatch with empty slice should be a no-op.
	rp := &RedisPublisher{client: nil}
	err := rp.PublishBatch(context.Background(), nil)
	require.NoError(
		t, err)

	err = rp.PublishBatch(context.Background(), []PubSubMessage{})
	require.NoError(
		t, err)
}

func TestPubSubMessage_Fields(t *testing.T) {
	t.Parallel()
	msg := PubSubMessage{Channel: "test:channel", Data: []byte("payload")}
	assert.Equal(t,
		"test:channel",
		msg.
			Channel)
	assert.Equal(t,
		"payload",
		string(
			msg.Data))
}
