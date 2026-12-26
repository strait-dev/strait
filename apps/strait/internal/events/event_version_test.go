package events

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The bytes of a live update are the contract: a new field goes after the ones there are.
func TestRelayLiveUpdatesNameTheirEvent(t *testing.T) {
	t.Parallel()

	t.Run("EVT-121 a feed update and a run status carry version, public event id and seq", func(t *testing.T) {
		t.Parallel()
		project, run := testutil.ID("relay-live-project"), testutil.ID("relay-live-run")
		memory := newRelayMemory()
		event := relayRunEvent(t, 7, project, run, topicRunStateChanged, "completed")
		event.CreatedAt = time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
		event.Payload = []byte(`{"run_id":"` + run + `","job_id":"job","from_state":"running","state":"completed"}`)
		memory.events = []store.OutboxEvent{event}
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		public := domain.PublicEventID(event.ID)
		require.NotEmpty(t, public)
		publicRun := publicid.Encode(domain.IDPrefixRun, run)
		require.Len(t, sinks.messages, 1)
		wantUpdate := fmt.Sprintf(`{"id":%q,"seq":7,"topic":"run.status_changed","table":"runs","aggregate_id":%q,"action":"update",`+
			`"record":%s,"timestamp":"2026-03-04T05:06:07Z","event_id":%q,"version":1}`,
			public, publicRun, `{"from_status":"running","job_id":"job","run_id":"`+publicRun+`","status":"completed"}`, public)
		assert.Equal(t, wantUpdate, string(sinks.messages[0].Data))
		require.Len(t, sinks.statuses, 1)
		wantStatus := fmt.Sprintf(`{"type":"status_change","run_id":%q,"job_id":"job","project_id":%q,"from":"running","to":"completed",`+
			`"seq":7,"timestamp":"2026-03-04T05:06:07Z","event_id":%q,"version":1}`,
			publicRun, project, public)
		assert.Equal(t, wantStatus, string(sinks.statuses[0].Data))
	})
}

func TestRelayHoldsBackAnUnknownPayloadVersion(t *testing.T) {
	t.Parallel()

	t.Run("EVT-121 an event of a newer shape is tried again and holds back its own aggregate only", func(t *testing.T) {
		t.Parallel()
		project := testutil.ID("relay-version-project")
		run, other := testutil.ID("relay-version-run"), testutil.ID("relay-version-other")
		memory := newRelayMemory()
		memory.subscriptions = []domain.WebhookSubscription{relaySubscription(project, "https://example.com", "*")}
		newer := relayRunEvent(t, 1, project, run, topicRunStateChanged, "running")
		newer.Version = maxEventVersion + 1
		memory.events = []store.OutboxEvent{
			newer,
			relayRunEvent(t, 2, project, run, topicRunStateChanged, "completed"),
			relayRunEvent(t, 3, project, other, topicRunStateChanged, "completed"),
		}
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, map[string]bool{memory.events[2].ID: true}, memory.published)
		require.Len(t, memory.webhooks, 1)
		assert.Equal(t, other, memory.webhooks[0].RunID)
		assert.Equal(t, []string{memory.events[2].ID}, envelopeIDs(t, sinks.messages))
		outcome := memory.outcomes[newer.ID]
		assert.Equal(t, 1, outcome.Attempts)
		assert.Contains(t, outcome.Error, sinkVersion)
		assert.NotNil(t, outcome.NextAttemptAt)
		assert.False(t, outcome.Failed)
	})
}
