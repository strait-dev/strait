package events

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

type namedEvent struct {
	name  string
	event store.OutboxEvent
}

// contractEvents is every topic the relay reads in every state it can name, for a
// project and for none, and with payloads that cannot be read. Each event has an
// aggregate of its own.
func contractEvents(t *testing.T, project string) []namedEvent {
	t.Helper()
	var events []namedEvent
	add := func(projectID, topic, aggregateType, aggregateID string, record map[string]any, label string) {
		event := relayCapturedEvent(t, len(events)+1, projectID, topic, aggregateType, aggregateID, record)
		name := topic + " " + label
		if projectID != project {
			name += " without a project"
		}
		events = append(events, namedEvent{name: name, event: event})
	}
	id := func(label string) string { return testutil.ID(fmt.Sprintf("contract-%s-%d", label, len(events))) }
	started := pipelineEventTime.Add(time.Second)

	for _, projectID := range []string{project, uuid.Nil.String()} {
		states := append(make([]string, 0, len(domain.RunStates())+1), "unknown")
		for _, state := range domain.RunStates() {
			states = append(states, string(state))
		}
		for _, topic := range []string{topicRunCreated, topicRunStateChanged, topicRunDeleted} {
			for _, state := range states {
				run := id("run")
				add(projectID, topic, "run", run, map[string]any{"run_id": run, "job_id": testutil.ID("relay-job"), "state": state}, state)
			}
		}
		for _, topic := range []string{topicPipelineRunCreated, topicPipelineRunStateChanged, topicPipelineRunUndoChanged, "pipeline_run.deleted"} {
			for _, state := range []string{"running", "paused", "completed", "failed", "timed_out", "canceled"} {
				for _, from := range []string{"running", "paused"} {
					run := id("pipeline-run")
					add(projectID, topic, "pipeline_run", run, map[string]any{"pipeline_run_id": run, "state": state, "from": from}, from+" to "+state)
				}
			}
		}
		for _, topic := range []string{topicStepRunCreated, topicStepRunStateChanged} {
			for _, state := range []string{"pending", "waiting", "running", "completed", "failed", "skipped", "canceled"} {
				for _, ran := range []bool{true, false} {
					step := id("step")
					record := map[string]any{"step_run_id": step, "state": state}
					if ran {
						record["started_at"] = started
					}
					add(projectID, topic, "pipeline_step_run", step, record, fmt.Sprintf("%s ran=%t", state, ran))
				}
			}
		}
		for _, topic := range []string{store.TopicApprovalCreated, store.TopicApprovalStateChanged} {
			for _, state := range []string{"pending", "approved", "rejected", "expired", "canceled"} {
				step, action := id("approval"), id("approval-of-action")
				add(projectID, topic, "approval", step, map[string]any{"approval_id": step, "step_run_id": "sr", "state": state}, state)
				add(projectID, topic, "approval", action, map[string]any{"approval_id": action, "action_id": "act", "state": state}, state+" of an action")
			}
		}
		for _, topic := range []string{topicEventWaitCreated, topicEventWaitChanged, "event_trigger.deleted"} {
			for _, state := range []string{"waiting", "received", "timed_out", "canceled"} {
				for _, wait := range []string{"wait-event", "wait-sleep", "wait-gone"} {
					add(projectID, topic, "event_trigger", wait, map[string]any{"event_trigger_id": wait, "state": state}, state+" "+wait)
				}
			}
		}
		for _, topic := range []string{"cache.job", "project.settings_updated", store.RecordAppendedTopic, domain.TopicBudgetBreached} {
			add(projectID, topic, "other", id("other"), map[string]any{"id": "x"}, "")
		}
	}
	for _, topic := range []string{
		topicRunStateChanged, topicPipelineRunStateChanged, topicStepRunStateChanged,
		store.TopicApprovalCreated, topicEventWaitChanged,
	} {
		add(project, topic, "unreadable", id("unreadable"), map[string]any{}, "with an empty payload")
		add(project, topic, "unreadable", id("unreadable"), map[string]any{}, "with a payload that is not an object")
		events[len(events)-1].event.Payload = json.RawMessage(`[1]`)
	}
	return events
}

// contractStore is what the export reads about the contract events.
func contractStore(project string, events []namedEvent) *relayMemory {
	memory := newRelayMemory()
	memory.waits = map[string]store.OutboxEventWait{
		"wait-event": {ProjectID: project, EventKey: "k", TriggerType: domain.TriggerTypeEvent, RequestedAt: pipelineEventTime},
		"wait-sleep": {ProjectID: project, EventKey: "s", TriggerType: domain.TriggerTypeSleep, RequestedAt: pipelineEventTime},
	}
	memory.details = map[string]store.OutboxRunDetail{}
	for i := range events {
		e := events[i]
		// Every other run is gone, so both kinds of finished run are covered.
		if i%2 == 0 {
			memory.details[e.event.AggregateID] = store.OutboxRunDetail{ProjectID: project, CreatedAt: pipelineEventTime}
		}
	}
	return memory
}

// The publishing pass marks events exported that the export will never read, so a
// row it wrongly judged absent is lost without a trace.
func TestRelayNeverMarksAnUnexportedRow(t *testing.T) {
	t.Parallel()

	t.Run("EVT-293 every event marked export-done had its analytics rows inserted", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		project := testutil.ID("contract-project")
		samples := contractEvents(t, project)

		export := func(memory *relayMemory, publish bool) []any {
			analytics := &relayRecords{}
			relay, _ := newTestRelay(t, memory, func(c *Config) {
				c.Analytics = analytics
				c.BatchSize = len(samples) + 1
			})
			if publish {
				require.NoError(t, relay.Drain(ctx))
				require.Empty(t, analytics.records, "publishing writes no analytics row")
			}
			require.NoError(t, relay.ExportPending(ctx))
			return analytics.records
		}

		// What the export writes for each event when it does read it.
		want := make([]any, 0, len(samples))
		alone := make([]int, len(samples))
		for i, sample := range samples {
			memory := contractStore(project, samples)
			memory.events = []store.OutboxEvent{sample.event}
			memory.published[sample.event.ID] = true
			records := export(memory, false)
			alone[i] = len(records)
			want = append(want, records...)
		}
		require.NotEmpty(t, want)

		marks := contractStore(project, samples)
		for _, sample := range samples {
			marks.events = append(marks.events, sample.event)
		}
		relay, _ := newTestRelay(t, marks, func(c *Config) {
			c.Analytics = &relayRecords{}
			c.BatchSize = len(samples) + 1
		})
		require.NoError(t, relay.Drain(ctx))
		var markedAtPublish int
		for i, sample := range samples {
			require.True(t, marks.published[sample.event.ID], sample.name)
			if marks.exported[sample.event.ID] {
				markedAtPublish++
				assert.Zero(t, alone[i], "%s is marked at publish and has a row", sample.name)
			}
		}
		assert.NotZero(t, markedAtPublish)

		memory := contractStore(project, samples)
		for _, sample := range samples {
			memory.events = append(memory.events, sample.event)
		}
		// A batch goes out one table at a time, in event order within a table.
		var grouped []any
		for _, group := range byTable(lo.Map(want, func(row any, _ int) pendingExport { return pendingExport{rows: []any{row}} })) {
			for _, pending := range group.events {
				grouped = append(grouped, pending.rows...)
			}
		}
		testutil.AssertEqual(t, export(memory, true), grouped)
		for _, sample := range samples {
			assert.True(t, memory.exported[sample.event.ID], "%s is left unmarked", sample.name)
		}
	})
}

// waitReadStore records the event waits each pass asks for.
type waitReadStore struct {
	*relayMemory

	reads [][]string
}

func (s *waitReadStore) InTx(ctx context.Context, fn func(Store) error) error {
	return s.relayMemory.InTx(ctx, func(Store) error { return fn(s) })
}

func (s *waitReadStore) ListOutboxEventWaits(ctx context.Context, system store.SystemScope, ids []string) (map[string]store.OutboxEventWait, error) {
	s.reads = append(s.reads, slices.Clone(ids))
	return s.relayMemory.ListOutboxEventWaits(ctx, system, ids)
}

func TestRelayExportBatch(t *testing.T) {
	t.Parallel()

	t.Run("EVT-294 a batch of every kind writes its rows table by table from one read of each source", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		project := testutil.ID("export-batch-project")
		run, gone := testutil.ID("export-batch-run"), testutil.ID("export-batch-gone")
		pipelineRun, step := testutil.ID("export-batch-wfr"), testutil.ID("export-batch-step")
		created, started, finished := pipelineEventTime.Add(-time.Second), pipelineEventTime, pipelineEventTime.Add(2*time.Second)
		received := pipelineEventTime.Add(5 * time.Second)

		runEvent := func(seq int, runID string) store.OutboxEvent {
			return relayCapturedEvent(t, seq, project, topicRunStateChanged, "run", runID, map[string]any{
				"run_id": runID, "job_id": "job", "state": "completed", "attempt": 2, "execution_mode": "http",
				"started_at": started, "finished_at": finished,
			})
		}
		memory := newRelayMemory()
		memory.details = map[string]store.OutboxRunDetail{run: {
			ProjectID: project, TriggeredBy: "api", Tags: []byte(`{"a":"b"}`), JobVersionID: "v1", CreatedAt: created,
			ComputeCostMicroUSD: 3, ReportedCostMicroUSD: 4,
		}}
		memory.waits = map[string]store.OutboxEventWait{
			"wait-1": {ProjectID: project, EventKey: "new", SourceType: "job_run", TimeoutSecs: 60, RequestedAt: created},
			"wait-2": {ProjectID: project, EventKey: "old", SourceType: "job_run", TimeoutSecs: 30, RequestedAt: pipelineEventTime},
		}
		memory.steps = map[string]store.OutboxStepRun{step: {ProjectID: project, Error: "boom"}}
		memory.events = []store.OutboxEvent{
			runEvent(1, run),
			relayStepEvent(t, 2, project, step, "failed", true),
			relayCapturedEvent(t, 3, project, topicEventWaitChanged, "event_trigger", "wait-2",
				map[string]any{"event_trigger_id": "wait-2", "state": "received", "received_at": received}),
			relayCapturedEvent(t, 4, project, store.TopicApprovalCreated, "approval", "approval", map[string]any{
				"approval_id": "approval", "run_id": "wfr", "step_run_id": "sr", "state": "pending", "requested_at": created,
			}),
			relayWaitEvent(t, 5, project, "wait-1"),
			relayPipelineEvent(t, 6, project, pipelineRun, topicPipelineRunStateChanged, "running", "completed"),
			runEvent(7, gone),
			relayCapturedEvent(t, 8, project, "project.settings_updated", "project", project, map[string]any{}),
		}
		for _, event := range memory.events {
			memory.published[event.ID] = true
		}
		recorded := &waitReadStore{relayMemory: memory}
		analytics := &relayRecords{}
		relay, _ := newTestRelay(t, memory, func(c *Config) {
			c.Analytics = analytics
			c.Store = recorded
		})

		require.NoError(t, relay.ExportPending(ctx))

		wfStarted, wfFinished := pipelineEventTime.Add(time.Second), pipelineEventTime.Add(3*time.Second)
		stepStarted, stepFinished := pipelineEventTime.Add(time.Second), pipelineEventTime.Add(1500*time.Millisecond)
		testutil.AssertEqual(t, analytics.records, []any{
			clickhouse.RunAnalyticsRecord{
				RunID: run, JobID: "job", ProjectID: project, Status: "completed", ExecutionMode: "http", Attempt: 2,
				TriggeredBy: "api", Tags: `{"a":"b"}`, JobVersionID: "v1", CreatedAt: created, StartedAt: &started,
				FinishedAt: &finished, DurationMs: 2000, QueueWaitMs: 1000, ComputeCostMicrousd: 3, CostMicrousd: 4,
			},
			clickhouse.RunAnalyticsRecord{
				RunID: gone, JobID: "job", ProjectID: project, Status: "completed", ExecutionMode: "http", Attempt: 2,
				CreatedAt: pipelineEventTime, StartedAt: &started, FinishedAt: &finished, DurationMs: 2000,
			},
			clickhouse.PipelineStepAnalyticsRecord{
				StepRunID: step, PipelineRunID: testutil.ID("relay-step-pipeline-run"), PipelineID: testutil.ID("relay-pipeline"),
				ProjectID: project, StepRef: "ref-failed", Status: "failed", DurationMs: 500, Attempt: 255, Error: "boom",
				CreatedAt: pipelineEventTime, StartedAt: &stepStarted, FinishedAt: &stepFinished,
			},
			clickhouse.EventTriggerEventRecord{
				TriggerID: "wait-2", EventKey: "old", ProjectID: project, SourceType: "job_run", Status: "received",
				TimeoutSecs: 30, WaitDurationMs: 5000, CreatedAt: pipelineEventTime, ReceivedAt: &received,
			},
			clickhouse.EventTriggerEventRecord{
				TriggerID: "wait-1", EventKey: "new", ProjectID: project, SourceType: "job_run", Status: "waiting",
				TimeoutSecs: 60, CreatedAt: created,
			},
			clickhouse.PipelineApprovalEventRecord{
				ApprovalID: "approval", PipelineRunID: "wfr", StepRunID: "sr", ProjectID: project,
				Status: "pending", RequestedAt: created,
			},
			clickhouse.PipelineRunAnalyticsRecord{
				PipelineRunID: pipelineRun, PipelineID: testutil.ID("relay-pipeline"), ProjectID: project, Status: "completed",
				TriggeredBy: "manual", DurationMs: 2000, CreatedAt: pipelineEventTime, StartedAt: &wfStarted, FinishedAt: &wfFinished,
			},
		})
		runIDs := []string{run, gone}
		slices.Sort(runIDs)
		assert.Equal(t, [][]string{runIDs}, memory.detailIDs)
		assert.Equal(t, [][]string{{"wait-1", "wait-2"}}, recorded.reads)
		assert.Equal(t, [][]string{{step}}, memory.stepReads)
		assert.Len(t, memory.exported, len(memory.events))
	})
}
