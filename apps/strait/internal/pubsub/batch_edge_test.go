package pubsub

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestPubSubMessage_EmptyData(t *testing.T) {
	t.Parallel()
	msg := PubSubMessage{Channel: "ch", Data: nil}
	assert.Nil(t, msg.Data)

	msg2 := PubSubMessage{Channel: "ch", Data: []byte{}}
	assert.Empty(t, msg2.
		Data,
	)
}

func TestPubSubMessage_EmptyChannel(t *testing.T) {
	t.Parallel()
	msg := PubSubMessage{Channel: "", Data: []byte("data")}
	assert.Empty(t,
		msg.Channel,
	)
}
