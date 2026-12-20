package events

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/store"
	"strait/internal/testutil"
)

func askedFor(action string) Asked {
	return Asked{
		Action: action, ActorID: "user-1", ActorType: "user", RemoteIP: "203.0.113.9", UserAgent: "cli/2",
		RequestID: "req-1", TraceID: "trace-1", AuthKind: "session", Details: map[string]any{"priority": 5, "run_id": "a lie"},
	}
}

// withAsked is the event as a store writes it for a run that somebody asked for.
func withAsked(t *testing.T, event store.OutboxEvent, asked json.RawMessage) store.OutboxEvent {
	t.Helper()
	var payload map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(event.Payload, &payload))
	payload[askedKey] = asked
	var err error
	event.Payload, err = json.Marshal(payload)
	require.NoError(t, err)
	return event
}

// REC-001: the created event of a run that somebody asked for leaves one entry, the one of the trigger, with the
// person, the address and the way they signed in. Nothing but the Record is told.
func TestAsked_REC001_TheEntryOfATriggerNamesWhoAsked(t *testing.T) {
	t.Parallel()
	project, run := testutil.ID("asked-project"), testutil.ID("asked-run")
	for action, want := range map[string]struct{ topic, kind, target string }{
		domain.AuditActionJobTriggered:      {topicRunCreated, "job", testutil.ID("relay-job")},
		domain.AuditActionJobBulkTriggered:  {topicRunCreated, "job", testutil.ID("relay-job")},
		domain.AuditActionWorkflowTriggered: {topicRunCreated, "workflow", testutil.ID("relay-job")},
		domain.AuditActionPipelineTriggered: {topicPipelineRunCreated, "pipeline", testutil.ID("relay-pipeline")},
	} {
		t.Run(action, func(t *testing.T) {
			t.Parallel()
			asked := askedFor(action)
			encoded, err := asked.Encode()
			require.NoError(t, err)
			event := relayRunEvent(t, 1, project, run, want.topic, "queued")
			if want.topic == topicPipelineRunCreated {
				event = relayPipelineEvent(t, 1, project, run, want.topic, "", "queued")
			}
			memory := newRelayMemory()
			memory.subscriptions = []domain.WebhookSubscription{relaySubscription(project, "https://example.com", "*")}
			memory.events = []store.OutboxEvent{withAsked(t, event, encoded)}
			relay, sinks := newTestRelay(t, memory)
			require.NoError(t, relay.Drain(t.Context()))
			require.NoError(t, relay.Drain(t.Context()))

			require.Len(t, memory.audits, 1)
			entry := memory.audits[0]
			var details map[string]any
			require.NoError(t, json.Unmarshal(entry.Details, &details))
			entry.Details = nil
			assert.Equal(t, domain.AuditEvent{
				ID: event.ID, ProjectID: project, ActorID: "user-1", ActorType: "user", Action: action,
				ResourceType: want.kind, ResourceID: want.target, RemoteIP: "203.0.113.9", UserAgent: "cli/2",
				RequestID: "req-1", TraceID: "trace-1", SchemaVersion: domain.AuditEventSchemaVersionCurrent,
			}, entry)
			assert.Equal(t, run, details["run_id"], "a fact of the event wins over a detail of the request")
			assert.Equal(t, want.target, details[want.kind+"_id"])
			assert.Equal(t, "session", details[domain.AuditDetailAuthenticatedWith])
			assert.InDelta(t, 5, details["priority"], 0)
			if want.kind == "workflow" {
				assert.Equal(t, true, details["created"])
			}
			for _, required := range domain.AuditActionSchemas[action].Required {
				if required != "batch_id" && required != "total" {
					assert.Contains(t, details, required)
				}
			}

			for _, hook := range memory.webhooks {
				assert.NotContains(t, string(hook.Payload), "203.0.113.9")
			}
			require.NotEmpty(t, sinks.messages)
			for _, message := range sinks.messages {
				assert.NotContains(t, string(message.Data), "203.0.113.9", "a live update says nothing of who asked")
				assert.Contains(t, string(message.Data), publicid.Encode(domain.IDPrefixRun, run))
			}
		})
	}
}

// REC-001: a value the relay cannot use never costs the run its entry or its webhooks.
func TestAsked_REC001_AValueItCannotReadLeavesThePlainEntry(t *testing.T) {
	t.Parallel()
	project, run := testutil.ID("asked-project"), testutil.ID("asked-run")
	for name, raw := range map[string]string{
		"not an object":            `"somebody"`,
		"an action of no trigger":  `{"action":"project.deleted","actor_id":"user-1"}`,
		"an action of another run": `{"action":"pipeline.triggered","actor_id":"user-1"}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			memory := newRelayMemory()
			memory.events = []store.OutboxEvent{withAsked(t, relayRunEvent(t, 1, project, run, topicRunCreated, "queued"), json.RawMessage(raw))}
			relay, _ := newTestRelay(t, memory)
			require.NoError(t, relay.Drain(t.Context()))
			require.Len(t, memory.audits, 1)
			assert.Equal(t, "run.created", memory.audits[0].Action)
			assert.Equal(t, runAuditActor, memory.audits[0].ActorID)
		})
	}
}

// REC-001: what only the entry says never refuses the trigger.
func TestAskedEncode_REC001_WhatATriggerSaves(t *testing.T) {
	t.Parallel()
	t.Run("a NUL is dropped, and text that looks like one stays", func(t *testing.T) {
		t.Parallel()
		asked := askedFor(domain.AuditActionJobTriggered)
		asked.UserAgent = "a\x00b" + `\u0000` + "\\\x00"
		encoded, err := asked.Encode()
		require.NoError(t, err)
		read, ok := readAsked(encoded, domain.RunKindJob)
		require.True(t, ok)
		assert.Equal(t, `ab\u0000\`, read.UserAgent)
	})
	t.Run("details without room are left out and said so", func(t *testing.T) {
		t.Parallel()
		asked := askedFor(domain.AuditActionJobTriggered)
		asked.Details["tag_keys"] = strings.Repeat("x", maxAskedBytes)
		encoded, err := asked.Encode()
		require.NoError(t, err)
		read, ok := readAsked(encoded, domain.RunKindJob)
		require.True(t, ok)
		assert.Equal(t, map[string]any{"details_left_out": true}, read.Details)
		assert.Equal(t, "user-1", read.ActorID)
		assert.Contains(t, asked.Details, "tag_keys", "the caller's value is not changed")
	})
	t.Run("an action of no trigger is a mistake of the caller", func(t *testing.T) {
		t.Parallel()
		_, err := (&Asked{Action: domain.AuditActionProjectDeleted}).Encode()
		require.ErrorIs(t, err, errAskedAction)
	})
}
