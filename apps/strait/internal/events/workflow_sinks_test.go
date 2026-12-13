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

var workflowEventTime = time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)

// relayWorkflowEvent is the row the capture trigger writes for a workflow run.
func relayWorkflowEvent(t *testing.T, seq int, projectID, workflowRunID, topic, from, state string) store.OutboxEvent {
	t.Helper()
	record := map[string]any{
		"workflow_run_id": workflowRunID,
		"workflow_id":     testutil.ID("relay-workflow"),
		"project_id":      projectID,
		"state":           state,
		"triggered_by":    "manual",
		"created_at":      workflowEventTime,
		"started_at":      workflowEventTime.Add(time.Second),
		"finished_at":     workflowEventTime.Add(3 * time.Second),
	}
	if from != "" {
		record["from"] = from
	}
	return relayCapturedEvent(t, seq, projectID, topic, "workflow_run", workflowRunID, record)
}

// relayStepEvent is the row the capture trigger writes for a workflow step run.
func relayStepEvent(t *testing.T, seq int, projectID, stepRunID, state string, started bool) store.OutboxEvent {
	t.Helper()
	record := map[string]any{
		"step_run_id":     stepRunID,
		"workflow_run_id": testutil.ID("relay-step-workflow-run"),
		"workflow_id":     testutil.ID("relay-workflow"),
		"project_id":      projectID,
		"step_ref":        "ref-" + state,
		"state":           state,
		"attempt":         300,
		"created_at":      workflowEventTime,
	}
	if started {
		record["started_at"] = workflowEventTime.Add(time.Second)
		record["finished_at"] = workflowEventTime.Add(1500 * time.Millisecond)
	}
	return relayCapturedEvent(t, seq, projectID, "workflow_step_run.state_changed", "workflow_step_run", stepRunID, record)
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
		CreatedAt:     workflowEventTime,
	}
}

func TestRelayWorkflowRunWebhooks(t *testing.T) {
	t.Parallel()
	project, other := testutil.ID("relay-wf-project"), testutil.ID("relay-wf-other")
	subscription := func(label, projectID string, types ...string) domain.WebhookSubscription {
		sub := relaySubscription(projectID, "https://example.com/"+label, types...)
		sub.ID = testutil.ID("relay-wf-sub-" + label)
		return sub
	}
	completedSub := subscription("completed", project, domain.WebhookEventWorkflowCompleted)
	failedSub := subscription("failed", project, domain.WebhookEventWorkflowFailed)

	for _, tc := range []struct {
		topic, state string
		want         []string
	}{
		{"workflow_run.state_changed", "completed", []string{completedSub.ID}},
		{"workflow_run.state_changed", "failed", []string{failedSub.ID}},
		{"workflow_run.state_changed", "timed_out", []string{failedSub.ID}},
		{"workflow_run.state_changed", "canceled", []string{failedSub.ID}},
		{"workflow_run.state_changed", "compensated", []string{failedSub.ID}},
		{"workflow_run.state_changed", "compensation_failed", []string{failedSub.ID}},
		{"workflow_run.state_changed", "running", nil},
		{"workflow_run.state_changed", "paused", nil},
		{"workflow_run.state_changed", "compensating", nil},
		{"workflow_run.created", "pending", nil},
		{"workflow_run.deleted", "completed", nil},
	} {
		t.Run(fmt.Sprintf("PIPE-191 %s %s", tc.topic, tc.state), func(t *testing.T) {
			t.Parallel()
			memory := newRelayMemory()
			memory.subscriptions = []domain.WebhookSubscription{
				completedSub, failedSub,
				subscription("runs-only", project, domain.WebhookEventRunFailed, domain.WebhookEventRunCompleted),
				subscription("other-project", other, "*"),
			}
			memory.channels = []domain.NotificationChannel{relayChannel(project)}
			memory.events = []store.OutboxEvent{
				relayWorkflowEvent(t, 1, project, testutil.ID("relay-wf-run"), tc.topic, "running", tc.state),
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

	t.Run("PIPE-191 EVT-040 the delivery carries the transition and a key from the event", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		memory.subscriptions = []domain.WebhookSubscription{subscription("all", project, "*")}
		run := testutil.ID("relay-wf-run")
		memory.events = []store.OutboxEvent{
			relayWorkflowEvent(t, 1, project, run, "workflow_run.state_changed", "running", "completed"),
		}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		require.Len(t, memory.webhooks, 1)
		delivery := memory.webhooks[0]
		want := fmt.Sprintf(`{"from":"running","project_id":%q,"reason":"","timestamp":"2026-03-04T05:06:07Z",`+
			`"to":"completed","type":"workflow_status_change","workflow_id":%q,"workflow_run_id":%q}`,
			project, testutil.ID("relay-workflow"), run)
		// The bytes are the contract, key order included: a receiver may hash them.
		assert.Equal(t, want, string(delivery.Payload))
		assert.Equal(t, "event:"+memory.events[0].ID+":"+delivery.SubscriptionID, delivery.DedupeKey)
		assert.Equal(t, project, delivery.ProjectID)
		assert.Empty(t, delivery.RunID)
		assert.Empty(t, delivery.JobID)
		assert.Equal(t, domain.WebhookRetryPolicyExponential, delivery.RetryPolicy)
	})
}

// relayRecords collects every record the export inserts.
type relayRecords struct{ records []any }

func (r *relayRecords) Insert(_ context.Context, records []any) error {
	r.records = append(r.records, records...)
	return nil
}

func (r *relayRecords) Healthy(context.Context) bool { return true }

func TestRelayWorkflowAnalytics(t *testing.T) {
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

	t.Run("EVT-220 a workflow run gets one row, for the first final state it reaches", func(t *testing.T) {
		t.Parallel()
		compensated, canceledWhilePending := testutil.ID("relay-wfa-compensated"), testutil.ID("relay-wfa-canceled")
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{
			relayWorkflowEvent(t, 1, project, compensated, "workflow_run.created", "", "pending"),
			relayWorkflowEvent(t, 2, project, compensated, "workflow_run.state_changed", "pending", "running"),
			relayWorkflowEvent(t, 3, project, compensated, "workflow_run.state_changed", "running", "failed"),
			relayWorkflowEvent(t, 4, project, compensated, "workflow_run.state_changed", "failed", "compensating"),
			relayWorkflowEvent(t, 5, project, compensated, "workflow_run.state_changed", "compensating", "compensated"),
			relayWorkflowEvent(t, 6, project, canceledWhilePending, "workflow_run.state_changed", "pending", "canceled"),
			relayWorkflowEvent(t, 7, project, canceledWhilePending, "workflow_run.deleted", "", "canceled"),
		}

		records := export(t, memory)

		started, finished := workflowEventTime.Add(time.Second), workflowEventTime.Add(3*time.Second)
		row := func(runID, status string) clickhouse.WorkflowRunAnalyticsRecord {
			return clickhouse.WorkflowRunAnalyticsRecord{
				WorkflowRunID: runID, WorkflowID: testutil.ID("relay-workflow"), ProjectID: project,
				Status: status, TriggeredBy: "manual", DurationMs: 2000,
				CreatedAt: workflowEventTime, StartedAt: &started, FinishedAt: &finished,
			}
		}
		testutil.AssertEqual(t, records, []any{row(compensated, "failed"), row(canceledWhilePending, "canceled")})
	})

	t.Run("PIPE-185 a step that ran gets a row with its error and a bounded attempt", func(t *testing.T) {
		t.Parallel()
		done, failed := testutil.ID("relay-wfa-done"), testutil.ID("relay-wfa-failed")
		foreign := testutil.ID("relay-wfa-foreign")
		memory := newRelayMemory()
		memory.stepErrors = map[string]store.OutboxStepError{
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

		started, finished := workflowEventTime.Add(time.Second), workflowEventTime.Add(1500*time.Millisecond)
		row := func(stepRunID, status, stepError string) clickhouse.WorkflowStepAnalyticsRecord {
			return clickhouse.WorkflowStepAnalyticsRecord{
				StepRunID: stepRunID, WorkflowRunID: testutil.ID("relay-step-workflow-run"),
				WorkflowID: testutil.ID("relay-workflow"), ProjectID: project, StepRef: "ref-" + status,
				Status: status, DurationMs: 500, Attempt: 255, Error: stepError,
				CreatedAt: workflowEventTime, StartedAt: &started, FinishedAt: &finished,
			}
		}
		testutil.AssertEqual(t, records, []any{
			row(done, "completed", ""), row(failed, "failed", "exit status 1"), row(foreign, "canceled", ""),
		})
		require.Len(t, memory.stepErrorReads, 1, "one read for the pass")
		assert.ElementsMatch(t, []string{failed, foreign}, memory.stepErrorReads[0], "only steps that did not complete")
	})
}

func TestRelayWorkflowSubscriptionMatch(t *testing.T) {
	t.Parallel()

	t.Run("DOM-102 a workflow state goes once to each subscription that names it or takes every type", func(t *testing.T) {
		t.Parallel()
		project := testutil.ID("relay-wf-match-project")
		memory := newRelayMemory()
		for label, types := range map[string][]string{
			"named": {domain.WebhookEventRunFailed, domain.WebhookEventWorkflowFailed},
			"every": {"*"},
			"both":  {"*", domain.WebhookEventWorkflowFailed},
			"other": {domain.WebhookEventWorkflowCompleted},
			"none":  {},
		} {
			sub := relaySubscription(project, "https://example.com/"+label, types...)
			sub.ID = label
			memory.subscriptions = append(memory.subscriptions, sub)
		}
		memory.events = []store.OutboxEvent{
			relayWorkflowEvent(t, 1, project, testutil.ID("relay-wf-match-run"), topicWorkflowRunStateChanged, "running", "failed"),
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
