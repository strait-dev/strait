package events

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func bufferedEvent(t *testing.T, project, job string, asked json.RawMessage) store.OutboxEvent {
	t.Helper()
	event := relayRunEvent(t, 1, project, testutil.ID("buffered"), topicRunCreated, "queued")
	payload, err := json.Marshal(triggerBufferedPayload{JobID: job, Asked: asked})
	require.NoError(t, err)
	event.Topic, event.AggregateType, event.AggregateID, event.Payload = store.TopicTriggerBuffered, "job", job, payload
	return event
}

// REC-001: a trigger that a job debounces or batches creates no run, and still leaves one entry with who asked. Nothing
// but the Record is told.
func TestBuffered_REC001_ATriggerWithoutARunLeavesOneEntry(t *testing.T) {
	t.Parallel()
	project, job := testutil.ID("buffered-project"), testutil.ID("buffered-job")
	asked := askedFor(domain.AuditActionJobTriggered)
	asked.Details = map[string]any{"debounced": true, "job_id": "a lie", "change": "a lie"}
	encoded, err := asked.Encode()
	require.NoError(t, err)
	for name, tt := range map[string]struct {
		asked     json.RawMessage
		actor     string
		debounced any
	}{
		"somebody asked":                    {asked: encoded, actor: "user-1", debounced: true},
		"an asker it cannot read":           {asked: json.RawMessage(`"somebody"`), actor: runAuditActor},
		"an asker of a pipeline":            {asked: json.RawMessage(`{"action":"pipeline.triggered","actor_id":"user-1"}`), actor: runAuditActor},
		"no asker, from an older statement": {actor: runAuditActor},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			memory := newRelayMemory()
			memory.subscriptions = []domain.WebhookSubscription{relaySubscription(project, "https://example.com", "*")}
			memory.events = []store.OutboxEvent{bufferedEvent(t, project, job, tt.asked)}
			relay, sinks := newTestRelay(t, memory)
			require.NoError(t, relay.Drain(t.Context()))
			require.NoError(t, relay.Drain(t.Context()))

			require.Len(t, memory.audits, 1)
			entry := memory.audits[0]
			assert.Equal(t, memory.events[0].ID, entry.ID)
			assert.Equal(t, []string{project, domain.AuditActionJobTriggered, "job", job, tt.actor},
				[]string{entry.ProjectID, entry.Action, entry.ResourceType, entry.ResourceID, entry.ActorID})
			var details map[string]any
			require.NoError(t, json.Unmarshal(entry.Details, &details))
			assert.Equal(t, "buffered", details["change"])
			assert.Equal(t, job, details["job_id"])
			assert.Equal(t, tt.debounced, details["debounced"])
			assert.NotContains(t, details, "run_id")
			assert.Empty(t, memory.webhooks)
			assert.Empty(t, sinks.messages)
		})
	}
}
