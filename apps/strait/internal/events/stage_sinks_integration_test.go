//go:build integration

package events_test

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// PIPE-186: the move of a step and the event that tells of it commit together, so a
// channel hears of each committed move once and of no other.
func TestRelayStageNotificationsOnPostgres_PIPE186(t *testing.T) {
	f := newOutboxFixture(t)
	channel := &domain.NotificationChannel{
		ProjectID: f.project, ChannelType: "webhook", Name: "ops", Config: json.RawMessage(`{"url":"https://example.com/ops"}`), Enabled: true,
	}
	require.NoError(t, f.queries.CreateNotificationChannel(f.ctx, channel))
	pipeline := testutil.MustCreatePipeline(t, f.ctx, f.queries, &testutil.PipelineOpts{ProjectID: &f.project})
	define := func(config string) *domain.PipelineStep {
		step := testutil.BuildPipelineStep(pipeline.ID, &testutil.PipelineStepOpts{JobID: &f.job.ID})
		step.StageNotifications = json.RawMessage(config)
		require.NoError(t, f.queries.CreatePipelineStep(f.ctx, step))
		return step
	}
	told, quiet := define(`{"on_complete":true,"on_failure":true}`), define(`{"on_complete":"yes"}`)
	require.NoError(t, f.queries.CreatePipelineVersionSnapshot(f.ctx, pipeline.ID, pipeline.Version))
	run := testutil.MustCreatePipelineRun(t, f.ctx, f.queries, pipeline.ID, &testutil.PipelineRunOpts{ProjectID: &f.project})
	first := testutil.MustCreatePipelineStepRun(t, f.ctx, f.queries, run.ID, told.ID, &testutil.PipelineStepRunOpts{StepRef: &told.StepRef})
	second := testutil.MustCreatePipelineStepRun(t, f.ctx, f.queries, run.ID, quiet.ID, &testutil.PipelineStepRunOpts{StepRef: &quiet.StepRef})

	rolledBack := errors.New("rolled back")
	require.ErrorIs(t, f.queries.WithTxQueries(f.ctx, func(tx *store.Queries) error {
		require.NoError(t, tx.UpdateStepRunStatus(f.ctx, first.ID, domain.StepFailed, nil))
		return rolledBack
	}), rolledBack)
	require.NoError(t, f.queries.UpdateStepRunStatus(f.ctx, first.ID, domain.StepRunning, nil))
	require.NoError(t, f.queries.UpdateStepRunStatus(f.ctx, first.ID, domain.StepCompleted, nil))
	require.NoError(t, f.queries.UpdateStepRunStatus(f.ctx, second.ID, domain.StepCompleted, nil))

	relay, _ := f.relay(t)
	require.NoError(t, relay.Drain(f.ctx))
	require.NoError(t, relay.Drain(f.ctx))

	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM notification_deliveries`))
	var channelID, eventType, payload string
	require.NoError(t, eventsDB.Pool.QueryRow(f.ctx,
		`SELECT channel_id::text, event_type, payload::text FROM notification_deliveries`).Scan(&channelID, &eventType, &payload))
	assert.Equal(t, channel.ID, channelID)
	assert.Equal(t, "step.completed", eventType)
	var body map[string]any
	require.NoError(t, json.Unmarshal([]byte(payload), &body))
	assert.Equal(t, first.ID, body["step_run_id"])
	assert.Equal(t, told.StepRef, body["step_ref"])
}
