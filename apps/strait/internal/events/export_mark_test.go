package events

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// rowCounter takes every row and counts them.
type rowCounter struct{ rows int }

func (c *rowCounter) Insert(_ context.Context, records []any) error {
	c.rows += len(records)
	return nil
}

func (*rowCounter) Healthy(context.Context) bool { return true }

// exportSamples is one event of every kind the relay reads, with the rows the
// analytics export writes for it noted in want.
func exportSamples(t *testing.T, project string) []struct {
	name  string
	event store.OutboxEvent
	rows  bool
} {
	t.Helper()
	run := testutil.ID("export-mark-run")
	return []struct {
		name  string
		event store.OutboxEvent
		rows  bool
	}{
		{"run created", relayRunEvent(t, 1, project, run, topicRunCreated, "queued"), false},
		{"run started", relayRunEvent(t, 2, project, run, topicRunStateChanged, "running"), false},
		{"run waiting", relayRunEvent(t, 3, project, run, topicRunStateChanged, "waiting"), false},
		{"run completed", relayRunEvent(t, 4, project, run, topicRunStateChanged, "completed"), true},
		{"run failed", relayRunEvent(t, 5, project, run, topicRunStateChanged, "failed"), true},
		{"run deleted", relayRunEvent(t, 6, project, run, topicRunDeleted, "completed"), false},
		{"pipeline run started", relayPipelineEvent(t, 7, project, testutil.ID("export-mark-wfr-1"), "pipeline_run.state_changed", "paused", "running"), false},
		{"pipeline run completed", relayPipelineEvent(t, 8, project, testutil.ID("export-mark-wfr-2"), "pipeline_run.state_changed", "running", "completed"), true},
		{"pipeline step not started", relayStepEvent(t, 9, project, testutil.ID("export-mark-step-1"), "pending", false), false},
		{"pipeline step finished", relayStepEvent(t, 10, project, testutil.ID("export-mark-step-2"), "completed", true), true},
		{"event wait created", relayWaitEvent(t, 11, project, "wait-1"), true},
		{"event wait received", relayCapturedEvent(t, 12, project, topicEventWaitChanged, "event_trigger", "wait-1",
			map[string]any{"event_trigger_id": "wait-1", "project_id": project, "state": "received", "received_at": time.Now()}), true},
		{"approval requested", relayCapturedEvent(t, 13, project, store.TopicApprovalCreated, "approval", "approval-1",
			map[string]any{"approval_id": "approval-1", "run_id": "wfr", "step_run_id": "step", "state": "pending", "requested_at": time.Now()}), true},
		{"project settings changed", relayCapturedEvent(t, 14, project, "project.settings_updated", "project", project,
			map[string]any{"project_id": project}), false},
		{"cache invalidation", relayCapturedEvent(t, 15, project, "cache.jobs", "jobs", "job-1", map[string]any{}), false},
	}
}

// EVT-064: the publishing pass marks an event exported when the analytics export
// would write nothing for it, and leaves every other event to the export. An event
// that has a row must never be marked before its row is in.
func TestRelayMarksRowlessEventsExportedWhenPublished(t *testing.T) {
	t.Parallel()
	project := testutil.ID("export-mark-project")
	samples := exportSamples(t, project)
	waits := map[string]store.OutboxEventWait{
		"wait-1": {ProjectID: project, EventKey: "k", ExpiresAt: time.Now().Add(time.Hour)},
	}

	for _, sample := range samples {
		name := "EVT-064 " + sample.name
		if !sample.rows {
			name = "EVT-064 EVT-219 " + sample.name
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			memory := newRelayMemory()
			memory.waits = waits
			memory.events = []store.OutboxEvent{sample.event}
			analytics := &rowCounter{}
			relay, _ := newTestRelay(t, memory, func(c *Config) { c.Analytics = analytics })

			require.NoError(t, relay.Drain(ctx))
			require.True(t, memory.published[sample.event.ID])
			markedAtPublish := memory.exported[sample.event.ID]
			assert.Equal(t, !sample.rows, markedAtPublish, "an event is marked at publish exactly when it has no row")
			assert.Zero(t, analytics.rows, "publishing writes no analytics row")

			require.NoError(t, relay.ExportPending(ctx))
			assert.True(t, memory.exported[sample.event.ID], "the export leaves the event marked")
			assert.Equal(t, sample.rows, analytics.rows > 0, "the export writes a row for exactly the events that have one")
			if markedAtPublish {
				assert.Zero(t, analytics.rows, "an event marked at publish has no row to lose")
			}
		})
	}
}

// EVT-064: with no analytics store every published event is marked, as before.
func TestRelayWithoutAnalyticsMarksEveryEventExported(t *testing.T) {
	t.Parallel()

	t.Run("EVT-219 with no exporter the export is skipped and every published event is marked", func(t *testing.T) {
		t.Parallel()
		project := testutil.ID("export-mark-none-project")
		memory := newRelayMemory()
		for _, sample := range exportSamples(t, project) {
			memory.events = append(memory.events, sample.event)
		}
		relay, _ := newTestRelay(t, memory)
		require.NoError(t, relay.Drain(context.Background()))
		assert.Len(t, memory.exported, len(memory.events))
	})
}

// EVT-069: a process that starts while the analytics store is down has no exporter. The
// events it publishes must wait for one that has, or the prune would drop them unexported.
func TestRelayWithoutItsExporterLeavesEventsToExport(t *testing.T) {
	t.Parallel()
	project := testutil.ID("export-mark-outage-project")
	memory := newRelayMemory()
	samples := exportSamples(t, project)
	for _, sample := range samples {
		memory.events = append(memory.events, sample.event)
	}
	relay, _ := newTestRelay(t, memory, func(c *Config) { c.ExportConfigured = true })

	require.NoError(t, relay.Drain(context.Background()))

	for _, sample := range samples {
		assert.True(t, memory.published[sample.event.ID], sample.name)
		assert.Equal(t, !sample.rows, memory.exported[sample.event.ID], "EVT-069 %s", sample.name)
	}
}
