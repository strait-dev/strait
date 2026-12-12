package pubsub

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEVT215_OddMessagesArePublishedWithoutHarm(t *testing.T) {
	t.Parallel()
	f := newMuxFixture(t)
	oversized := bytes.Repeat([]byte("x"), 1<<20)

	t.Run("EVT-215 a nil payload arrives empty", func(t *testing.T) {
		t.Parallel()
		sub := f.subscribe(t, "run:nil")

		require.NoError(t, f.publisher.Publish(t.Context(), "run:nil", nil))
		assert.Empty(t, receive(t, sub))
	})

	t.Run("EVT-215 an oversized payload arrives whole", func(t *testing.T) {
		t.Parallel()
		sub := f.subscribe(t, "run:oversized")

		require.NoError(t, f.publisher.Publish(t.Context(), "run:oversized", oversized))
		assert.Len(t, receive(t, sub), len(oversized))
	})

	t.Run("EVT-215 an empty channel reaches nobody", func(t *testing.T) {
		t.Parallel()
		sub := f.subscribe(t, "run:named")

		require.NoError(t, f.publisher.Publish(t.Context(), "", []byte("lost")))
		require.NoError(t, f.publisher.PublishBatch(t.Context(), []PubSubMessage{
			{Channel: "", Data: nil},
			{Channel: "run:named", Data: []byte("after")},
		}))
		assert.Equal(t, "after", receive(t, sub))
	})
}
