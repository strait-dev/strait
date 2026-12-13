package events

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil"
)

// refusingSinks fails every publish to Redis and counts the attempts.
type refusingSinks struct {
	batches       int
	invalidations int
}

var errRedisDown = errors.New("redis is down")

func (s *refusingSinks) PublishBatch(context.Context, []pubsub.PubSubMessage) error {
	s.batches++
	return errRedisDown
}

func (s *refusingSinks) PublishInvalidations(context.Context, []domain.CacheInvalidation) error {
	s.invalidations++
	return errRedisDown
}

// A live update or an invalidation that Redis refuses costs only itself: the
// pass commits its delivery rows and marks, so nothing is retried or lost.
func TestEVT269_RelayPassSurvivesAFailedRedisPublish_EVT207(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-outage-project")
	first := testutil.ID("relay-outage-run-a")
	second := testutil.ID("relay-outage-run-b")

	memory := newRelayMemory()
	memory.subscriptions = []domain.WebhookSubscription{relaySubscription(project, "https://example.com/hook", "run.completed")}
	memory.channels = []domain.NotificationChannel{relayChannel(project)}
	memory.events = []store.OutboxEvent{
		relayRunEvent(t, 1, project, first, topicRunStateChanged, "completed"),
		{
			Seq:           2,
			ID:            testutil.ID("relay-outage-cache-event"),
			ProjectID:     project,
			Topic:         cacheTopicPrefix + "job",
			AggregateType: "job",
			AggregateID:   testutil.ID("relay-job"),
			Payload:       []byte(`{"id":"` + testutil.ID("relay-job") + `","version":2}`),
		},
	}
	sinks := &refusingSinks{}
	relay, _ := newTestRelay(t, memory, func(c *Config) {
		c.Realtime = sinks
		c.Cache = sinks
	})

	require.NoError(t, relay.Drain(context.Background()))

	assert.Equal(t, 1, sinks.batches, "the live update was attempted once")
	assert.Equal(t, 1, sinks.invalidations, "the invalidation was attempted once")
	assert.Len(t, memory.webhooks, 1)
	assert.Len(t, memory.notifications, 1)
	assert.Len(t, memory.audits, 1)
	for _, event := range memory.events {
		assert.True(t, memory.published[event.ID], "event %d is marked published", event.Seq)
	}

	// The next pass delivers the next event, and the failed publishes are not
	// attempted again.
	memory.events = append(memory.events, relayRunEvent(t, 3, project, second, topicRunStateChanged, "completed"))
	require.NoError(t, relay.Drain(context.Background()))

	assert.Equal(t, 2, sinks.batches)
	assert.Equal(t, 1, sinks.invalidations)
	assert.Len(t, memory.webhooks, 2)
	assert.True(t, memory.published[memory.events[2].ID])
}
