package events

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func stageEvent(t *testing.T, seq int, project, topic, stepRunID, stepRef, state string) store.OutboxEvent {
	t.Helper()
	return relayCapturedEvent(t, seq, project, topic, "pipeline_step_run", stepRunID, map[string]any{
		"step_run_id": stepRunID, "pipeline_run_id": "run-1", "pipeline_id": "pipeline-1", "step_ref": stepRef, "state": state,
	})
}

func TestRelayStageNotifications(t *testing.T) {
	t.Parallel()
	project, stepRun := testutil.ID("stage-project"), testutil.ID("stage-step-run")
	const all = `{"on_complete":true,"on_failure":true,"on_skipped":true}`
	for name, tc := range map[string]struct {
		topic, state, config string
		want                 string
	}{
		"complete":             {state: "completed", config: all, want: "step.completed"},
		"fail":                 {state: "failed", config: all, want: "step.failed"},
		"skip":                 {state: "skipped", config: all, want: "step.skipped"},
		"a cancel is not told": {state: "canceled", config: all},
		"a start is not told":  {state: "running", config: all},
		"a copy is not told":   {topic: topicStepRunCreated, state: "completed", config: all},
		"not asked for":        {state: "failed", config: `{"on_complete":true}`},
		"null":                 {state: "failed", config: `null`},
		"null field":           {state: "failed", config: `{"on_failure":null}`},
		"no config":            {state: "failed"},
		"bad JSON is logged":   {state: "failed", config: `{"on_failure":`},
		"a bad flag is logged": {state: "failed", config: `{"on_failure":"yes"}`},
		"a list is logged":     {state: "failed", config: `[true]`},
	} {
		t.Run("PIPE-186 "+name, func(t *testing.T) {
			t.Parallel()
			memory := newRelayMemory()
			everywhere, staging, production := relayChannel(project), relayChannel(project), relayChannel(project)
			staging.ID, staging.EnvironmentID = testutil.ID("stage-ch-staging"), "staging"
			production.ID, production.EnvironmentID = testutil.ID("stage-ch-production"), "production"
			memory.channels = []domain.NotificationChannel{everywhere, staging, production, relayChannel(testutil.ID("stage-other"))}
			memory.stages = map[string]store.OutboxStepStage{
				stepRun: {ProjectID: project, EnvironmentID: "staging", Config: json.RawMessage(tc.config)},
			}
			topic := lo.CoalesceOrEmpty(tc.topic, topicStepRunStateChanged)
			memory.events = []store.OutboxEvent{stageEvent(t, 1, project, topic, stepRun, `a"<b>`, tc.state)}
			relay, _ := newTestRelay(t, memory)
			require.NoError(t, relay.Drain(t.Context()))
			assert.Len(t, memory.published, 1, "the event is done whatever its definition says")

			if tc.want == "" {
				assert.Empty(t, memory.notifications)
				return
			}
			assert.ElementsMatch(t, []string{everywhere.ID, staging.ID},
				lo.Map(memory.notifications, func(d domain.NotificationDelivery, _ int) string { return d.ChannelID }))
			assert.Equal(t, tc.want, memory.notifications[0].EventType)
			assert.Equal(t, deliveryKey(memory.events[0].ID, memory.notifications[0].ChannelID), memory.notifications[0].DedupeKey)
			var body map[string]any
			require.NoError(t, json.Unmarshal(memory.notifications[0].Payload, &body))
			assert.Equal(t, map[string]any{
				"pipeline_id": "pipeline-1", "pipeline_run_id": "run-1", "step_ref": `a"<b>`, "step_run_id": stepRun,
				"status": tc.state, "triggered_at": "2026-03-04T05:06:07Z",
			}, body, "ids and the status only: never an output or an error")
		})
	}
}

func TestRelayStageNotificationsReadOnlyForAChannel(t *testing.T) {
	t.Parallel()
	project, stepRun := testutil.ID("stage-project"), testutil.ID("stage-step-run")
	memory := newRelayMemory()
	memory.fail["stages"] = errors.New("must not be read")
	memory.events = []store.OutboxEvent{stageEvent(t, 1, project, topicStepRunStateChanged, stepRun, "a", "completed")}
	relay, _ := newTestRelay(t, memory)
	require.NoError(t, relay.Drain(t.Context()), "a project with no channel costs no read of its definitions")
	assert.Len(t, memory.published, 1)

	// The step run of an event is looked up by an id from its payload.
	memory = newRelayMemory()
	memory.channels = []domain.NotificationChannel{relayChannel(project)}
	memory.stages = map[string]store.OutboxStepStage{
		stepRun: {ProjectID: testutil.ID("stage-other"), Config: json.RawMessage(`{"on_complete":true}`)},
	}
	memory.events = []store.OutboxEvent{stageEvent(t, 1, project, topicStepRunStateChanged, stepRun, "a", "completed")}
	relay, _ = newTestRelay(t, memory)
	require.NoError(t, relay.Drain(t.Context()))
	assert.Empty(t, memory.notifications, "another project's step tells nobody")
}
