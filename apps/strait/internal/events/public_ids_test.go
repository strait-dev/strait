package events

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
)

// everyNewsEvent is one event of each kind the relay tells somebody about, with an id in every field that can hold one.
func everyNewsEvent(t *testing.T, memory *relayMemory, project string) map[string]store.OutboxEvent {
	t.Helper()
	id := domain.NewIDString
	run, pipelineRun, stepRun, wait, held, workflowRun := id(), id(), id(), id(), id(), id()
	memory.facts = map[string]RunFacts{
		run:         {ProjectID: project, Kind: domain.RunKindJob, TargetID: id(), VersionID: id(), ParentRunID: id()},
		workflowRun: {ProjectID: project, Kind: domain.RunKindWorkflow, TargetID: id(), VersionID: id()},
		pipelineRun: {ProjectID: project, Kind: domain.RunKindPipeline, TargetID: id(), VersionID: id(), ParentRunID: id()},
		held:        {ProjectID: project, Kind: domain.RunKindWorkflow, TargetID: id(), VersionID: id(), ParentRunID: id()},
	}
	memory.waits = map[string]store.OutboxEventWait{wait: {
		ProjectID: project, EventKey: "order", NotifyURL: "https://example.com/wait", ExpiresAt: time.Now(),
	}}
	memory.stages = map[string]store.OutboxStepStage{stepRun: {ProjectID: project, Config: json.RawMessage(`{"on_failure":true}`)}}
	captured := func(topic, aggregateType, aggregate string, record map[string]any) store.OutboxEvent {
		return relayCapturedEvent(t, 1, project, topic, aggregateType, aggregate, record)
	}
	runRecord := func(runID string, kind domain.RunKind) map[string]any {
		return map[string]any{
			"run_id": runID, "job_id": id(), "kind": kind, "project_id": project, "from_state": "running", "state": "failed", "attempt": 1,
		}
	}
	pipelineRecord := map[string]any{"pipeline_run_id": pipelineRun, "pipeline_id": id(), "project_id": project, "state": "failed", "undo_state": "failed"}
	return map[string]store.OutboxEvent{
		"a job run":      captured(topicRunStateChanged, "run", run, runRecord(run, domain.RunKindJob)),
		"a workflow run": captured(topicRunStateChanged, "run", workflowRun, runRecord(workflowRun, domain.RunKindWorkflow)),
		"a pipeline run": captured(topicPipelineRunStateChanged, "pipeline_run", pipelineRun, pipelineRecord),
		"an undo":        captured(topicPipelineRunUndoChanged, "pipeline_run", pipelineRun, pipelineRecord),
		"a step":         stageOf(t, project, stepRun),
		"a wait":         relayWaitEvent(t, 1, project, wait),
		"an approval": captured(store.TopicApprovalCreated, "approval", id(), map[string]any{
			"approval_id": id(), "run_id": id(), "action_id": id(), "step_run_id": id(), "state": "pending",
		}),
		"a held run": captured(store.TopicWorkflowRunVersionHeld, "run", held, map[string]any{
			"run_id": held, "workflow_id": id(), "version_id": id(), "code_version": "build-41",
		}),
		"a failed cleanup": captured(store.TopicCleanupFailed, "run", run, map[string]any{
			"run_id": run, "parent_run_id": id(), "workflow_id": id(), "version_id": id(), "state": "failed",
		}),
		"a budget warning": captured(store.TopicSLOBudgetWarning, "job_slo", id(), map[string]any{"slo_id": id(), "job_id": id()}),
		"a job anomaly":    captured(store.TopicJobAnomaly, "job", id(), map[string]any{"job_id": id()}),
	}
}

func stageOf(t *testing.T, project, stepRun string) store.OutboxEvent {
	t.Helper()
	return relayCapturedEvent(t, 1, project, topicStepRunStateChanged, "pipeline_step_run", stepRun, map[string]any{
		"step_run_id": stepRun, "pipeline_run_id": domain.NewIDString(), "pipeline_id": domain.NewIDString(), "step_ref": "pay", "state": "failed",
	})
}

// REST-029: no live update and no body the relay writes for a webhook or a channel reaches a customer with a bare
// UUID. The relay saves a body with UUIDs, and its sender is the last to change it (publicid.Object).
func TestRelay_REST029_NoMessageCarriesABareUUID(t *testing.T) {
	t.Parallel()
	for name := range everyNewsEvent(t, newRelayMemory(), domain.NewIDString()) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			project := domain.NewIDString()
			memory := newRelayMemory()
			memory.events = []store.OutboxEvent{everyNewsEvent(t, memory, project)[name]}
			memory.subscriptions = []domain.WebhookSubscription{relaySubscription(project, "https://example.com", "*", domain.WebhookEventCleanupFailed)}
			memory.channels = []domain.NotificationChannel{relayChannel(project)}
			relay, sinks := newTestRelay(t, memory)
			require.NoError(t, relay.Drain(t.Context()))

			require.NotEmpty(t, len(memory.webhooks)+len(memory.notifications), "nobody was told")
			for _, delivery := range memory.webhooks {
				assert.Empty(t, publicidtest.Bare(publicid.Object(delivery.Payload)), "webhook %s", delivery.Payload)
			}
			for _, delivery := range memory.notifications {
				assert.Empty(t, publicidtest.Bare(publicid.Object(delivery.Payload)), "notification %s", delivery.Payload)
			}
			for _, update := range sinks.messages {
				assert.Empty(t, publicidtest.Bare(update.Data), "live update %s", update.Data)
			}
			for _, status := range sinks.statuses {
				// The stream of a run compares project_id with the project of the run, and changes it as it sends.
				assert.Equal(t, []string{"project_id"}, publicidtest.Bare(status.Data), "run status %s", status.Data)
			}
		})
	}
}

// REST-029: the event of a run of a workflow names the workflow under job_id, so the prefix is that of a workflow.
func TestRelay_REST029_TheDefinitionOfARunHasThePrefixOfItsKind(t *testing.T) {
	t.Parallel()
	project, run, workflow := domain.NewIDString(), domain.NewIDString(), domain.NewIDString()
	memory := newRelayMemory()
	memory.events = []store.OutboxEvent{relayCapturedEvent(t, 1, project, topicRunStateChanged, "run", run, map[string]any{
		"run_id": run, "job_id": workflow, "kind": domain.RunKindWorkflow, "state": "running", "from_state": "queued",
	})}
	relay, sinks := newTestRelay(t, memory)
	require.NoError(t, relay.Drain(t.Context()))

	want := publicid.Encode(domain.IDPrefixWorkflow, workflow)
	require.Len(t, sinks.statuses, 1)
	var status runStatusMessage
	require.NoError(t, json.Unmarshal(sinks.statuses[0].Data, &status))
	assert.Equal(t, want, status.JobID)
	require.Len(t, sinks.messages, 1)
	var update struct {
		Record runPayload `json:"record"`
	}
	require.NoError(t, json.Unmarshal(sinks.messages[0].Data, &update))
	assert.Equal(t, want, update.Record.JobID)
}
