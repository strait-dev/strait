package events

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingBarrier is a BarrierWriter that fails while failures > 0.
type recordingBarrier struct {
	mu       sync.Mutex
	failures int
	calls    []string
	written  []string
	versions []int64
}

func (b *recordingBarrier) WriteBarrier(_ context.Context, namespace, key string, version int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls = append(b.calls, namespace+"/"+key)
	if b.failures > 0 {
		b.failures--
		return errors.New("redis write timed out")
	}
	b.written = append(b.written, namespace+"/"+key)
	b.versions = append(b.versions, version)
	return nil
}

func barrierEvent(project, aggregate, payload string) store.OutboxEvent {
	return store.OutboxEvent{
		ID: uuid.Must(uuid.NewV7()).String(), ProjectID: project, Topic: cacheTopicPrefix + aggregate,
		AggregateType: aggregate, AggregateID: uuid.NewString(), Payload: json.RawMessage(payload), CreatedAt: time.Now(),
	}
}

// FAILOPEN-RELAY: a cache event that made an entry stale is delivered only once
// its barrier is in the shared cache.
func TestRelayBarrier(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-barrier-project")
	removed := func() store.OutboxEvent {
		return barrierEvent(project, "member_permission", `{"project_id":"p","user_id":"u","version":4}`)
	}

	t.Run("FAILOPEN-RELAY-1 the barrier is written before the event is delivered", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{
			removed(),
			barrierEvent(project, "api_key", `{"key_hash":"abc","version":3}`),
		}
		barrier := &recordingBarrier{}
		relay, sinks := newTestRelay(t, memory, func(c *Config) { c.Barrier = barrier })

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, []string{"permission/p\x00u", "authn_keys/abc"}, barrier.written)
		assert.Equal(t, int64(3), barrier.versions[1], "an API key carries its row's cache_version")
		assert.Len(t, memory.published, 2)
		assert.Equal(t, []string{"permission/p\x00u", "authn_keys/abc"}, sinks.invalidations,
			"the bus message still goes out for the nodes that hold a local copy")
	})

	t.Run("FAILOPEN-RELAY-2 a failed barrier keeps the event and it is written again", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		event := removed()
		memory.events = []store.OutboxEvent{event}
		barrier := &recordingBarrier{failures: 1}
		relay, sinks := newTestRelay(t, memory, func(c *Config) { c.Barrier = barrier })

		require.NoError(t, relay.Drain(t.Context()))
		assert.False(t, memory.published[event.ID], "an event whose barrier is not written is not delivered")
		assert.Empty(t, sinks.invalidations)
		assert.Equal(t, 1, memory.outcomes[event.ID].Attempts)
		require.NotNil(t, memory.outcomes[event.ID].NextAttemptAt)

		past := time.Now().Add(-time.Second)
		outcome := memory.outcomes[event.ID]
		outcome.NextAttemptAt = &past
		memory.outcomes[event.ID] = outcome

		require.NoError(t, relay.Drain(t.Context()))
		assert.True(t, memory.published[event.ID])
		assert.Equal(t, []string{"permission/p\x00u"}, barrier.written)
	})

	t.Run("FAILOPEN-RELAY-3 a removal is never given up on", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		event := removed()
		memory.events = []store.OutboxEvent{event}
		barrier := &recordingBarrier{failures: 100}
		relay, _ := newTestRelay(t, memory, func(c *Config) {
			c.Barrier = barrier
			c.MaxAttempts = 2
		})

		for range 6 {
			require.NoError(t, relay.Drain(t.Context()))
			past := time.Now().Add(-time.Second)
			outcome := memory.outcomes[event.ID]
			outcome.NextAttemptAt = &past
			memory.outcomes[event.ID] = outcome
		}

		assert.False(t, memory.outcomes[event.ID].Failed, "the attempt limit does not apply to a barrier")
		assert.False(t, memory.published[event.ID])
		assert.GreaterOrEqual(t, memory.outcomes[event.ID].Attempts, 6)
	})

	t.Run("FAILOPEN-RELAY-4 one failure stops the pass from calling Redis again", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		for range 5 {
			memory.events = append(memory.events, removed())
			memory.events[len(memory.events)-1].AggregateID = uuid.NewString()
		}
		barrier := &recordingBarrier{failures: 100}
		relay, _ := newTestRelay(t, memory, func(c *Config) { c.Barrier = barrier })

		require.NoError(t, relay.Drain(t.Context()))

		assert.Len(t, barrier.calls, 1, "the rest of the batch waits for the next pass")
		for _, event := range memory.events {
			assert.False(t, memory.published[event.ID])
		}
	})

	t.Run("FAILOPEN-RELAY-5 an event with no key needs no barrier", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{barrierEvent(project, "member_permission", `{"project_id":"p"}`)}
		barrier := &recordingBarrier{failures: 100}
		relay, _ := newTestRelay(t, memory, func(c *Config) { c.Barrier = barrier })

		require.NoError(t, relay.Drain(t.Context()))

		assert.Empty(t, barrier.calls)
		assert.Len(t, memory.published, 1)
	})

	t.Run("FAILOPEN-RELAY-7 a permission barrier is as new as the clock", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{removed()}
		barrier := &recordingBarrier{}
		relay, _ := newTestRelay(t, memory, func(c *Config) { c.Barrier = barrier })
		before := time.Now().UnixNano()

		require.NoError(t, relay.Drain(t.Context()))

		require.Len(t, barrier.versions, 1)
		assert.GreaterOrEqual(t, barrier.versions[0], before,
			"the row said version 4, which a deleted row's version never moves past; the API writes the clock")
	})
}
