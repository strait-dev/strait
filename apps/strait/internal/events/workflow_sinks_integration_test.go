//go:build integration

package events_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type collectedRecords struct{ records []any }

func (c *collectedRecords) Insert(_ context.Context, records []any) error {
	c.records = append(c.records, records...)
	return nil
}

func (c *collectedRecords) Healthy(context.Context) bool { return true }

// The status writes below are the ones the engine, the API and the reaper make.
// Nothing but the relay turns them into deliveries, live updates and analytics.
func TestRelayWorkflowSinksOnPostgres(t *testing.T) {
	f := newOutboxFixture(t)
	require.NoError(t, f.queries.CreateWebhookSubscription(f.ctx, &domain.WebhookSubscription{
		ProjectID: f.project, WebhookURL: "https://example.com/workflows",
		EventTypes: []string{domain.WebhookEventWorkflowFailed}, Secret: "whsec_test", Active: true,
	}))
	workflow := testutil.MustCreateWorkflow(t, f.ctx, f.queries, &testutil.WorkflowOpts{ProjectID: &f.project})
	step := testutil.MustCreateWorkflowStep(t, f.ctx, f.queries, workflow.ID, &testutil.WorkflowStepOpts{JobID: &f.job.ID})
	run := testutil.MustCreateWorkflowRun(t, f.ctx, f.queries, workflow.ID, &testutil.WorkflowRunOpts{ProjectID: &f.project})
	stepRun := testutil.MustCreateWorkflowStepRun(t, f.ctx, f.queries, run.ID, step.ID, nil)

	started := time.Now().Add(-time.Minute).UTC().Truncate(time.Millisecond)
	finished := started.Add(2 * time.Second)
	require.NoError(t, f.queries.UpdateWorkflowRunStatus(f.ctx, run.ID, domain.WfStatusPending, domain.WfStatusRunning,
		map[string]any{"started_at": started}))
	require.NoError(t, f.queries.UpdateStepRunStatus(f.ctx, stepRun.ID, domain.StepRunning,
		map[string]any{"started_at": started}))
	require.NoError(t, f.queries.UpdateStepRunStatus(f.ctx, stepRun.ID, domain.StepFailed,
		map[string]any{"finished_at": finished, "error": "endpoint returned 500"}))
	require.NoError(t, f.queries.UpdateWorkflowRunStatus(f.ctx, run.ID, domain.WfStatusRunning, domain.WfStatusFailed,
		map[string]any{"finished_at": finished}))

	analytics := &collectedRecords{}
	relay, sinks := f.relay(t, func(c *events.Config) { c.Analytics = analytics })
	require.NoError(t, relay.Drain(f.ctx))

	t.Run("PIPE-191 the failure is delivered once, and again by no later pass", func(t *testing.T) {
		require.NoError(t, relay.Drain(f.ctx))
		var payload, projectID string
		require.Equal(t, 1, f.count(t, `SELECT count(*) FROM webhook_deliveries`))
		require.NoError(t, eventsDB.Pool.QueryRow(f.ctx,
			`SELECT payload::text, project_id::text FROM webhook_deliveries`).Scan(&payload, &projectID))
		assert.Equal(t, f.project, projectID)
		var body map[string]any
		require.NoError(t, json.Unmarshal([]byte(payload), &body))
		assert.Equal(t, "workflow_status_change", body["type"])
		assert.Equal(t, run.ID, body["workflow_run_id"])
		assert.Equal(t, workflow.ID, body["workflow_id"])
		assert.Equal(t, "running", body["from"])
		assert.Equal(t, "failed", body["to"])
	})

	t.Run("PIPE-191 each state is sent live on the project's workflow run channel, in order", func(t *testing.T) {
		var states []string
		for _, envelope := range sinks.envelopes(t) {
			if envelope.channel == domain.RealtimeChannel(f.project, domain.RealtimeWorkflowRuns) {
				states = append(states, envelope.Record.State)
			}
		}
		assert.Equal(t, []string{"pending", "running", "failed"}, states)
	})

	t.Run("EVT-220 PIPE-185 the run and its failed step are exported", func(t *testing.T) {
		require.NoError(t, relay.ExportPending(f.ctx))
		require.Len(t, analytics.records, 2)
		stepRow, ok := analytics.records[0].(clickhouse.WorkflowStepAnalyticsRecord)
		require.True(t, ok, "%T", analytics.records[0])
		assert.Equal(t, stepRun.ID, stepRow.StepRunID)
		assert.Equal(t, workflow.ID, stepRow.WorkflowID)
		assert.Equal(t, f.project, stepRow.ProjectID)
		assert.Equal(t, "failed", stepRow.Status)
		assert.Equal(t, "endpoint returned 500", stepRow.Error)
		assert.Equal(t, uint64(2000), stepRow.DurationMs)
		runRow, ok := analytics.records[1].(clickhouse.WorkflowRunAnalyticsRecord)
		require.True(t, ok, "%T", analytics.records[1])
		assert.Equal(t, run.ID, runRow.WorkflowRunID)
		assert.Equal(t, "failed", runRow.Status)
		assert.Equal(t, domain.TriggerManual, runRow.TriggeredBy)
		assert.Equal(t, uint64(2000), runRow.DurationMs)
	})
}
