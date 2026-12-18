//go:build integration

package events_test

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The writes below are the ones the engine, the API and the reaper make. Nothing
// but the relay turns them into a notification and analytics rows.
func TestRelayApprovalAndEventWaitSinksOnPostgres(t *testing.T) {
	f := newOutboxFixture(t)
	pipeline := testutil.MustCreatePipeline(t, f.ctx, f.queries, &testutil.PipelineOpts{ProjectID: &f.project})
	step := testutil.MustCreatePipelineStep(t, f.ctx, f.queries, pipeline.ID, &testutil.PipelineStepOpts{JobID: &f.job.ID})
	run := testutil.MustCreatePipelineRun(t, f.ctx, f.queries, pipeline.ID, &testutil.PipelineRunOpts{ProjectID: &f.project})
	stepRun := testutil.MustCreatePipelineStepRun(t, f.ctx, f.queries, run.ID, step.ID, nil)

	requested := time.Now().Add(-time.Minute).UTC().Truncate(time.Millisecond)
	scope, err := store.NewProjectScope(f.project)
	require.NoError(t, err)
	approval, _, err := f.queries.CreateApproval(f.ctx, scope, store.ApprovalRequest{
		RunID: run.ID, StepRunID: stepRun.ID, Approvers: []string{"dana"}, TimeoutOutcome: "reject",
	})
	require.NoError(t, err)
	ended, err := f.queries.EndApprovals(f.ctx, store.NewSystemScope("test"),
		[]store.ApprovalEnd{{ID: approval.ID, State: "approved", ReasonCode: "approved_as_requested"}})
	require.NoError(t, err)
	require.Len(t, ended, 1)
	decided := ended[0].DecidedAt

	expires := requested.Add(time.Hour)
	wait := func(key, notifyURL string) *domain.EventTrigger {
		trigger := &domain.EventTrigger{
			ID: "evt:" + uuid.Must(uuid.NewV7()).String(), EventKey: key, ProjectID: f.project,
			SourceType: domain.EventSourcePipelineStep, PipelineRunID: run.ID, PipelineStepRunID: stepRun.ID,
			Status: domain.EventTriggerStatusWaiting, TimeoutSecs: 3600,
			RequestedAt: requested, ExpiresAt: expires, NotifyURL: notifyURL,
		}
		require.NoError(t, f.queries.CreateEventTrigger(f.ctx, trigger))
		return trigger
	}
	announced := wait("announced", "https://example.com/waits")
	silent := wait("silent", "")
	// An instance of the release before this one writes the delivery itself, after
	// the commit.
	hooked := wait("hooked", "https://example.com/waits")
	require.NoError(t, f.queries.CreateWebhookDelivery(f.ctx, &domain.WebhookDelivery{
		EventTriggerID: hooked.ID, WebhookURL: hooked.NotifyURL, Status: domain.WebhookStatusPending,
		MaxAttempts: 5, Payload: json.RawMessage(`{}`),
	}))

	analytics := &collectedRecords{}
	relay, _ := f.relay(t, func(c *events.Config) { c.Analytics = analytics })
	require.NoError(t, relay.Drain(f.ctx))
	require.NoError(t, relay.Drain(f.ctx))

	deliveries := func(triggerID string) int {
		return f.count(t, `SELECT count(*) FROM webhook_deliveries WHERE event_trigger_id = $1`, triggerID)
	}

	t.Run("PIPE-102 a wait with a notify URL is announced once", func(t *testing.T) {
		require.Equal(t, 1, deliveries(announced.ID))
		var url, status, retryPolicy, projectID, payload string
		var maxAttempts int
		require.NoError(t, eventsDB.Pool.QueryRow(f.ctx, `
			SELECT webhook_url, status, webhook_retry_policy, max_attempts, project_id::text, payload::text
			FROM webhook_deliveries WHERE event_trigger_id = $1`, announced.ID,
		).Scan(&url, &status, &retryPolicy, &maxAttempts, &projectID, &payload))
		assert.Equal(t, announced.NotifyURL, url)
		assert.Equal(t, domain.WebhookStatusPending, status)
		assert.Equal(t, domain.WebhookRetryPolicyExponential, retryPolicy)
		assert.Equal(t, 5, maxAttempts)
		assert.Equal(t, f.project, projectID)
		var body map[string]any
		require.NoError(t, json.Unmarshal([]byte(payload), &body))
		sentExpiry, err := time.Parse(time.RFC3339Nano, fmt.Sprint(body["expires_at"]))
		require.NoError(t, err)
		assert.True(t, expires.Equal(sentExpiry), "expires_at %s", body["expires_at"])
		delete(body, "expires_at")
		for _, identity := range []string{"event_id", "seq", "version"} {
			assert.NotEmpty(t, body[identity], "the body names its event by %s", identity)
			delete(body, identity)
		}
		assert.Equal(t, map[string]any{
			"event_key": "announced", "trigger_id": announced.ID, "project_id": f.project,
			"callback_url": "/v1/events/announced/send",
		}, body)
	})

	t.Run("PIPE-102 a wait with no notify URL is not announced", func(t *testing.T) {
		assert.Zero(t, deliveries(silent.ID))
	})

	t.Run("PIPE-102 a wait an older instance already announced is not announced again", func(t *testing.T) {
		assert.Equal(t, 1, deliveries(hooked.ID))
	})

	t.Run("PIPE-112 EVT-220 the request, the decision and the waits are exported", func(t *testing.T) {
		require.NoError(t, relay.ExportPending(f.ctx))
		var exported []clickhouse.PipelineApprovalEventRecord
		waits := map[string]clickhouse.EventTriggerEventRecord{}
		for _, record := range analytics.records {
			switch r := record.(type) {
			case clickhouse.PipelineApprovalEventRecord:
				exported = append(exported, r)
			case clickhouse.EventTriggerEventRecord:
				waits[r.TriggerID] = r
			}
		}

		require.Len(t, exported, 2)
		for i, status := range []string{"pending", "approved"} {
			assert.Equal(t, status, exported[i].Status)
			assert.Equal(t, approval.ID, exported[i].ApprovalID)
			assert.Equal(t, run.ID, exported[i].PipelineRunID)
			assert.Equal(t, stepRun.ID, exported[i].StepRunID)
			assert.Equal(t, f.project, exported[i].ProjectID)
			assert.True(t, approval.RequestedAt.Equal(exported[i].RequestedAt), "requested at %s", exported[i].RequestedAt)
		}
		assert.Nil(t, exported[0].ApprovedAt)
		require.NotNil(t, exported[1].ApprovedAt)
		assert.True(t, decided.Equal(*exported[1].ApprovedAt))

		require.Len(t, waits, 3)
		row := waits[silent.ID]
		assert.True(t, requested.Equal(row.CreatedAt))
		row.CreatedAt = time.Time{}
		assert.Equal(t, clickhouse.EventTriggerEventRecord{
			TriggerID: silent.ID, EventKey: "silent", ProjectID: f.project,
			SourceType: domain.EventSourcePipelineStep, Status: domain.EventTriggerStatusWaiting, TimeoutSecs: 3600,
		}, row)
	})
}

// The status changes below are the ones the API, the engine and the reaper make.
// Nothing but the relay turns them into analytics rows.
func TestRelayClosedEventWaitAnalyticsOnPostgres(t *testing.T) {
	f := newOutboxFixture(t)
	requested := time.Now().Add(-time.Minute).UTC().Truncate(time.Millisecond)
	received := requested.Add(20 * time.Second)

	wait := func(key, triggerType, status string, receivedAt *time.Time) string {
		trigger := &domain.EventTrigger{
			ID: "evt:" + uuid.Must(uuid.NewV7()).String(), EventKey: key, ProjectID: f.project,
			SourceType: domain.EventSourceJobRun, TriggerType: triggerType,
			Status: domain.EventTriggerStatusWaiting, TimeoutSecs: 60,
			RequestedAt: requested, ExpiresAt: requested.Add(time.Hour),
		}
		require.NoError(t, f.queries.CreateEventTrigger(f.ctx, trigger))
		require.NoError(t, f.queries.UpdateEventTriggerStatusFrom(f.ctx, trigger.ID,
			domain.EventTriggerStatusWaiting, status, nil, receivedAt, ""))
		return trigger.ID
	}
	answered := wait("answered", domain.TriggerTypeEvent, domain.EventTriggerStatusReceived, &received)
	expired := wait("expired", domain.TriggerTypeEvent, domain.EventTriggerStatusTimedOut, nil)
	slept := wait("slept", domain.TriggerTypeSleep, domain.EventTriggerStatusReceived, &received)

	analytics := &collectedRecords{}
	relay, _ := f.relay(t, func(c *events.Config) { c.Analytics = analytics })
	require.NoError(t, relay.Drain(f.ctx))
	require.NoError(t, relay.ExportPending(f.ctx))

	closed := map[string][]clickhouse.EventTriggerEventRecord{}
	for _, record := range analytics.records {
		if r, ok := record.(clickhouse.EventTriggerEventRecord); ok && r.Status != domain.EventTriggerStatusWaiting {
			closed[r.TriggerID] = append(closed[r.TriggerID], r)
		}
	}

	t.Run("EVT-220 a received wait is exported once with how long it waited", func(t *testing.T) {
		require.Len(t, closed[answered], 1)
		row := closed[answered][0]
		assert.Equal(t, domain.EventTriggerStatusReceived, row.Status)
		assert.Equal(t, uint64(20_000), row.WaitDurationMs)
		require.NotNil(t, row.ReceivedAt)
		assert.True(t, received.Equal(*row.ReceivedAt))
		assert.True(t, requested.Equal(row.CreatedAt))
	})

	t.Run("EVT-220 a timed out wait is exported once", func(t *testing.T) {
		require.Len(t, closed[expired], 1)
		row := closed[expired][0]
		assert.Equal(t, domain.EventTriggerStatusTimedOut, row.Status)
		assert.GreaterOrEqual(t, row.WaitDurationMs, uint64(time.Minute.Milliseconds()))
		assert.Nil(t, row.ReceivedAt)
	})

	t.Run("EVT-220 a sleep that ended is not exported as received", func(t *testing.T) {
		assert.Empty(t, closed[slept])
	})
}
