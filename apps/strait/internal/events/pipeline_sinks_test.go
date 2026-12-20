package events

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

var pipelineEventTime = time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)

// relayPipelineEvent is the row the capture trigger writes for a pipeline run.
func relayPipelineEvent(t *testing.T, seq int, projectID, pipelineRunID, topic, from, state string) store.OutboxEvent {
	t.Helper()
	record := map[string]any{
		"pipeline_run_id": pipelineRunID,
		"pipeline_id":     testutil.ID("relay-pipeline"),
		"project_id":      projectID,
		"state":           state,
		"triggered_by":    "manual",
		"created_at":      pipelineEventTime,
		"started_at":      pipelineEventTime.Add(time.Second),
		"finished_at":     pipelineEventTime.Add(3 * time.Second),
	}
	if from != "" {
		record["from"] = from
	}
	return relayCapturedEvent(t, seq, projectID, topic, "pipeline_run", pipelineRunID, record)
}

// relayStepEvent is the row the capture trigger writes for a pipeline step run.
func relayStepEvent(t *testing.T, seq int, projectID, stepRunID, state string, started bool) store.OutboxEvent {
	t.Helper()
	record := map[string]any{
		"step_run_id":     stepRunID,
		"pipeline_run_id": testutil.ID("relay-step-pipeline-run"),
		"pipeline_id":     testutil.ID("relay-pipeline"),
		"project_id":      projectID,
		"step_ref":        "ref-" + state,
		"state":           state,
		"attempt":         300,
		"created_at":      pipelineEventTime,
	}
	if started {
		record["started_at"] = pipelineEventTime.Add(time.Second)
		record["finished_at"] = pipelineEventTime.Add(1500 * time.Millisecond)
	}
	return relayCapturedEvent(t, seq, projectID, "pipeline_step_run.state_changed", "pipeline_step_run", stepRunID, record)
}

func relayCapturedEvent(t *testing.T, seq int, projectID, topic, aggregateType, aggregateID string, record map[string]any) store.OutboxEvent {
	t.Helper()
	payload, err := json.Marshal(record)
	require.NoError(t, err)
	return store.OutboxEvent{
		Seq:           int64(seq),
		ID:            uuid.Must(uuid.NewV7()).String(),
		ProjectID:     projectID,
		Topic:         topic,
		AggregateType: aggregateType,
		AggregateID:   aggregateID,
		Payload:       payload,
		CreatedAt:     pipelineEventTime,
		Version:       1,
	}
}

func TestRelayPipelineRunWebhooks(t *testing.T) {
	t.Parallel()
	project, other := testutil.ID("relay-wf-project"), testutil.ID("relay-wf-other")
	subscription := func(label, projectID string, types ...string) domain.WebhookSubscription {
		sub := relaySubscription(projectID, "https://example.com/"+label, types...)
		sub.ID = testutil.ID("relay-wf-sub-" + label)
		return sub
	}
	completedSub := subscription("completed", project, domain.WebhookEventRunCompleted)
	failedSub := subscription("failed", project, domain.WebhookEventRunFailed)
	timedOutSub := subscription("timed-out", project, domain.WebhookEventRunTimedOut)
	canceledSub := subscription("canceled", project, domain.WebhookEventRunCanceled)
	runningSub := subscription("running", project, "run.running")

	for _, tc := range []struct {
		topic, state string
		want         []string
	}{
		{"pipeline_run.state_changed", "completed", []string{completedSub.ID}},
		{"pipeline_run.state_changed", "failed", []string{failedSub.ID}},
		{"pipeline_run.state_changed", "timed_out", []string{timedOutSub.ID}},
		{"pipeline_run.state_changed", "canceled", []string{canceledSub.ID}},
		{"pipeline_run.state_changed", "running", []string{runningSub.ID}},
		{"pipeline_run.state_changed", "paused", nil},
		{"pipeline_run.created", "running", []string{runningSub.ID}},
		{"pipeline_run.deleted", "completed", nil},
	} {
		t.Run(fmt.Sprintf("PIPE-191 %s %s", tc.topic, tc.state), func(t *testing.T) {
			t.Parallel()
			memory := newRelayMemory()
			memory.subscriptions = []domain.WebhookSubscription{
				completedSub, failedSub, timedOutSub, canceledSub, runningSub,
				subscription("old-names", project, "pipeline.completed", "pipeline.failed"),
				subscription("other-project", other, "*"),
			}
			memory.channels = []domain.NotificationChannel{relayChannel(project)}
			memory.events = []store.OutboxEvent{
				relayPipelineEvent(t, 1, project, testutil.ID("relay-wf-run"), tc.topic, "running", tc.state),
			}
			relay, sinks := newTestRelay(t, memory)

			require.NoError(t, relay.Drain(context.Background()))

			subscribed := make([]string, 0, len(memory.webhooks))
			for _, delivery := range memory.webhooks {
				subscribed = append(subscribed, delivery.SubscriptionID)
			}
			assert.ElementsMatch(t, tc.want, subscribed)
			assert.Empty(t, memory.notifications)
			assert.Empty(t, memory.audits)
			assert.Equal(t, []string{memory.events[0].ID}, envelopeIDs(t, sinks.messages), "the live update")
		})
	}

	t.Run("PIPE-160 the end of an undo is an event of its own, and not a second failure", func(t *testing.T) {
		t.Parallel()
		doneSub := subscription("undo-done", project, domain.WebhookEventUndoCompleted)
		undoFailedSub := subscription("undo-failed", project, domain.WebhookEventUndoFailed)
		for undo, want := range map[string][]string{
			"running": {},
			"done":    {doneSub.ID},
			"failed":  {undoFailedSub.ID},
		} {
			memory := newRelayMemory()
			memory.subscriptions = []domain.WebhookSubscription{completedSub, failedSub, doneSub, undoFailedSub}
			run := testutil.ID("relay-wf-undo")
			memory.events = []store.OutboxEvent{relayCapturedEvent(t, 1, project, "pipeline_run.undo_changed", "pipeline_run", run, map[string]any{
				"pipeline_run_id": run, "pipeline_id": testutil.ID("relay-pipeline"), "project_id": project,
				"state": "failed", "undo_state": undo, "failure_reason": "job_error",
			})}
			relay, _ := newTestRelay(t, memory)

			require.NoError(t, relay.Drain(context.Background()))

			subscribed := make([]string, 0, len(memory.webhooks))
			for _, delivery := range memory.webhooks {
				subscribed = append(subscribed, delivery.SubscriptionID)
				assert.JSONEq(t, fmt.Sprintf(`{"event_id":%q,"failure_reason":"job_error","from":"","project_id":%q,"reason":"","seq":1,"timestamp":"2026-03-04T05:06:07Z",`+
					`"to":"failed","type":"pipeline_undo_change","undo_status":%q,"version":1,"pipeline_id":%q,"pipeline_run_id":%q}`,
					domain.PublicEventID(memory.events[0].ID), project, undo, testutil.ID("relay-pipeline"), run), string(delivery.Payload))
			}
			assert.Equal(t, want, subscribed, undo)
		}
	})

	t.Run("PIPE-191 EVT-040 the delivery is that of any run, with a key from the event", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		memory.subscriptions = []domain.WebhookSubscription{subscription("all", project, "*")}
		run, parent, version := testutil.ID("relay-wf-run"), testutil.ID("relay-wf-parent"), testutil.ID("relay-wf-version")
		memory.details = map[string]store.OutboxRunDetail{run: {ProjectID: project, Result: json.RawMessage(`{"ok":true}`)}}
		memory.facts = map[string]RunFacts{run: {
			ProjectID: project, Kind: domain.RunKindPipeline, TargetID: testutil.ID("relay-pipeline"), VersionID: version, ParentRunID: parent,
		}}
		memory.events = []store.OutboxEvent{
			relayPipelineEvent(t, 1, project, run, "pipeline_run.state_changed", "running", "completed"),
		}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		require.Len(t, memory.webhooks, 1)
		delivery := memory.webhooks[0]
		want := fmt.Sprintf(`{"attempt":1,"error":"","event_id":%q,"kind":"pipeline","parent_run_id":%q,"project_id":%q,"result":{"ok":true},`+
			`"run_id":%q,"seq":1,"status":"completed","target":{"id":%q,"kind":"pipeline","version_id":%q},"timestamp":"2026-03-04T05:06:07Z",`+
			`"type":"run.completed","version":1}`,
			domain.PublicEventID(memory.events[0].ID), parent, project, run, testutil.ID("relay-pipeline"), version)
		// The bytes are the contract, key order included: a receiver may hash them.
		assert.Equal(t, want, string(delivery.Payload))
		assert.Equal(t, "event:"+memory.events[0].ID+":"+delivery.SubscriptionID, delivery.DedupeKey)
		assert.Equal(t, project, delivery.ProjectID)
		assert.Equal(t, run, delivery.RunID)
		assert.Empty(t, delivery.JobID)
		assert.Equal(t, domain.WebhookRetryPolicyExponential, delivery.RetryPolicy)
	})
}

// relayRecords collects every record the export inserts.
type relayRecords struct{ records []any }

func (r *relayRecords) Insert(_ context.Context, _ clickhouse.Batch, records []any) error {
	r.records = append(r.records, records...)
	return nil
}

func TestRelayPipelineAnalytics(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-wfa-project")
	export := func(t *testing.T, memory *relayMemory) []any {
		t.Helper()
		analytics := &relayRecords{}
		relay, _ := newTestRelay(t, memory, func(c *Config) { c.Analytics = analytics })
		require.NoError(t, relay.Drain(context.Background()))
		require.NoError(t, relay.ExportPending(context.Background()))
		assert.Len(t, memory.exported, len(memory.events))
		return analytics.records
	}

	t.Run("EVT-220 a pipeline run gets one row, for the final state it reaches and not for its undo", func(t *testing.T) {
		t.Parallel()
		undone, canceled := testutil.ID("relay-wfa-undone"), testutil.ID("relay-wfa-canceled")
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{
			relayPipelineEvent(t, 1, project, undone, "pipeline_run.created", "", "running"),
			relayPipelineEvent(t, 2, project, undone, "pipeline_run.state_changed", "running", "failed"),
			relayPipelineEvent(t, 3, project, undone, "pipeline_run.undo_changed", "", "failed"),
			relayPipelineEvent(t, 4, project, undone, "pipeline_run.undo_changed", "", "failed"),
			relayPipelineEvent(t, 5, project, canceled, "pipeline_run.state_changed", "running", "canceled"),
			relayPipelineEvent(t, 6, project, canceled, "pipeline_run.deleted", "", "canceled"),
		}

		records := export(t, memory)

		started, finished := pipelineEventTime.Add(time.Second), pipelineEventTime.Add(3*time.Second)
		row := func(runID, status string) clickhouse.PipelineRunAnalyticsRecord {
			return clickhouse.PipelineRunAnalyticsRecord{
				PipelineRunID: runID, PipelineID: testutil.ID("relay-pipeline"), ProjectID: project,
				Status: status, TriggeredBy: "manual", DurationMs: 2000,
				CreatedAt: pipelineEventTime, StartedAt: &started, FinishedAt: &finished,
			}
		}
		testutil.AssertEqual(t, records, []any{row(undone, "failed"), row(canceled, "canceled")})
	})

	t.Run("PIPE-185 a step that ran gets a row with its error and a bounded attempt", func(t *testing.T) {
		t.Parallel()
		done, failed := testutil.ID("relay-wfa-done"), testutil.ID("relay-wfa-failed")
		foreign := testutil.ID("relay-wfa-foreign")
		memory := newRelayMemory()
		memory.steps = map[string]store.OutboxStepRun{
			// Left over from the try before the one that completed.
			done:    {ProjectID: project, Error: "exit status 2"},
			failed:  {ProjectID: project, Error: "exit status 1"},
			foreign: {ProjectID: testutil.ID("relay-wfa-elsewhere"), Error: "another project's error"},
		}
		memory.events = []store.OutboxEvent{
			relayStepEvent(t, 1, project, done, "completed", true),
			relayStepEvent(t, 2, project, failed, "failed", true),
			relayStepEvent(t, 3, project, foreign, "canceled", true),
			relayStepEvent(t, 4, project, testutil.ID("relay-wfa-skipped"), "skipped", false),
			relayStepEvent(t, 5, project, testutil.ID("relay-wfa-running"), "running", true),
		}

		records := export(t, memory)

		started, finished := pipelineEventTime.Add(time.Second), pipelineEventTime.Add(1500*time.Millisecond)
		row := func(stepRunID, status, stepError string) clickhouse.PipelineStepAnalyticsRecord {
			return clickhouse.PipelineStepAnalyticsRecord{
				StepRunID: stepRunID, PipelineRunID: testutil.ID("relay-step-pipeline-run"),
				PipelineID: testutil.ID("relay-pipeline"), ProjectID: project, StepRef: "ref-" + status,
				Status: status, DurationMs: 500, Attempt: 255, Error: stepError,
				CreatedAt: pipelineEventTime, StartedAt: &started, FinishedAt: &finished,
			}
		}
		testutil.AssertEqual(t, records, []any{
			row(done, "completed", ""), row(failed, "failed", "exit status 1"), row(foreign, "canceled", ""),
		})
		require.Len(t, memory.stepReads, 1, "one read for the pass")
		assert.ElementsMatch(t, []string{done, failed, foreign}, memory.stepReads[0])
	})
}

func TestRelayPipelineSubscriptionMatch(t *testing.T) {
	t.Parallel()

	t.Run("DOM-102 a pipeline state goes once to each subscription that names it or takes every type", func(t *testing.T) {
		t.Parallel()
		project := testutil.ID("relay-wf-match-project")
		memory := newRelayMemory()
		for label, types := range map[string][]string{
			"named": {domain.WebhookEventApprovalRequested, domain.WebhookEventRunFailed},
			"every": {"*"},
			"both":  {"*", domain.WebhookEventRunFailed},
			"other": {domain.WebhookEventRunCompleted},
			"none":  {},
		} {
			sub := relaySubscription(project, "https://example.com/"+label, types...)
			sub.ID = label
			memory.subscriptions = append(memory.subscriptions, sub)
		}
		memory.events = []store.OutboxEvent{
			relayPipelineEvent(t, 1, project, testutil.ID("relay-wf-match-run"), topicPipelineRunStateChanged, "running", "failed"),
		}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		delivered := make([]string, 0, len(memory.webhooks))
		for _, delivery := range memory.webhooks {
			delivered = append(delivered, delivery.SubscriptionID)
		}
		assert.ElementsMatch(t, []string{"named", "every", "both"}, delivered)
	})
}
