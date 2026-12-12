package pubsub

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FuzzPubSubMessageSerialization exercises JSON round-trip serialization of
// PubSubMessage with arbitrary channel names and data payloads.
func FuzzPubSubMessageSerialization(f *testing.F) {
	f.Add("channel:updates", []byte(`{"run_id":"r-1"}`))
	f.Add("", []byte(``))
	f.Add("ch\x00null", []byte{0x00, 0xff})
	f.Add(string(make([]byte, 4096)), []byte("data"))
	f.Add("run:abc-123:status", []byte(`null`))
	f.Add("channel/with/slashes", []byte(`[]`))
	f.Add("channel.with.dots", []byte(`"string payload"`))

	f.Fuzz(func(t *testing.T, channel string, data []byte) {
		msg := PubSubMessage{
			Channel: channel,
			Data:    data,
		}

		// Marshal must not panic.
		encoded, err := json.Marshal(msg) //nolint:musttag // marshals by field name on purpose
		require.NoError(
			t, err)

		// Unmarshal must not panic.
		var decoded PubSubMessage
		require.NoError(
			t, json.Unmarshal(encoded,
				&decoded)) //nolint:musttag // marshals by field name on purpose
		// JSON holds only valid UTF-8: each invalid byte becomes the replacement character.
		assert.Equal(t, string([]rune(channel)), decoded.Channel)
	})
}

// FuzzNewSubscriptionClose exercises creating and closing subscriptions.
func FuzzNewSubscriptionClose(f *testing.F) {
	f.Add(true)
	f.Add(false)

	f.Fuzz(func(t *testing.T, closeImmediately bool) {
		ch := make(chan []byte, 1)
		called := false
		sub := NewSubscription(ch, func() { called = true })

		if closeImmediately {
			sub.Close()
			assert.True(t, called)
		}
	})
}
