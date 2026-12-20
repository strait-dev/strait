//go:build integration

package events_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/publicid"
	"strait/internal/store"
	"strait/internal/testutil"
)

// warehouse is an analytics store that keeps what it accepts, and a repeated
// batch once. outage makes the numbered Insert call, counted from one, fail with
// the store down; refuse names a run whose timeline rows are turned away while the
// store stays up.
type warehouse struct {
	mu     sync.Mutex
	calls  int
	outage int
	refuse string
	seen   map[string]bool
	runs   []clickhouse.RunAnalyticsRecord
	events []clickhouse.RunEventRecord
}

func (w *warehouse) Insert(_ context.Context, batch clickhouse.Batch, records []any) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls++
	if w.calls == w.outage {
		return errors.New("connection refused")
	}
	for _, record := range records {
		if event, ok := record.(clickhouse.RunEventRecord); ok && event.RunID == w.refuse {
			return clickhouse.ErrRefused
		}
	}
	token := clickhouse.TableOf(records[0]) + " " + batch.Token
	if w.seen[token] {
		return nil
	}
	if w.seen == nil {
		w.seen = map[string]bool{}
	}
	w.seen[token] = true
	for _, record := range records {
		switch row := record.(type) {
		case clickhouse.RunAnalyticsRecord:
			w.runs = append(w.runs, row)
		case clickhouse.RunEventRecord:
			w.events = append(w.events, row)
		}
	}
	return nil
}

func (w *warehouse) eventIDs() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return lo.Map(w.events, func(e clickhouse.RunEventRecord, _ int) string { return e.EventID })
}

// completedRun takes a new run of the job through running to completed, with
// extra log lines on its timeline.
func (f outboxFixture) completedRun(t *testing.T, job *domain.Job, logs ...domain.RunEvent) *domain.JobRun {
	t.Helper()
	run := testutil.MustCreateRun(t, f.ctx, f.queries, job, nil)
	require.NoError(t, f.queries.UpdateRunStatus(f.ctx, run.ID, run.Status, domain.RunStateRunning,
		map[string]any{"started_at": run.CreatedAt.Add(1500 * time.Millisecond)}))
	for _, log := range logs {
		log.RunID = run.ID
		require.NoError(t, f.queries.InsertEvent(f.ctx, &log))
	}
	require.NoError(t, f.queries.UpdateRunStatus(f.ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
		map[string]any{"finished_at": run.CreatedAt.Add(2 * time.Second)}))
	return run
}

// timelineIDs returns the run_events ids of the runs.
func (f outboxFixture) timelineIDs(t *testing.T, runIDs ...string) []string {
	t.Helper()
	rows, err := eventsDB.Pool.Query(f.ctx, `SELECT id::text FROM run_events WHERE run_id = ANY($1::uuid[])`, runIDs)
	require.NoError(t, err)
	var ids []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	return ids
}

func (f outboxFixture) exporter(t *testing.T, w *warehouse, pageSize int) *events.Relay {
	t.Helper()
	relay, _ := f.relay(t, func(c *events.Config) {
		c.Analytics = w
		c.TimelinePageSize = pageSize
	})
	require.NoError(t, relay.Drain(f.ctx))
	return relay
}

func (f outboxFixture) unexported(t *testing.T) int {
	t.Helper()
	return f.count(t, `SELECT count(*) FROM event_outbox WHERE published_at IS NOT NULL AND exported_at IS NULL`)
}

func TestRelayExportsTheRunAndItsTimeline(t *testing.T) {
	t.Run("EVT-217 a finished run is one row with its queue wait and cost", func(t *testing.T) {
		f := newOutboxFixture(t)
		run := f.completedRun(t, f.job)
		// The run's final move may already have recorded its flat compute cost
		// under the same key; pin it to a known value either way.
		f.exec(t, `
			INSERT INTO billing_cost_events (idempotency_key, org_id, project_id, period_date, dispatch_mode, compute_cost_microusd, run_id)
			VALUES ('strait:cost_recorded:' || $2::text, '', $1, current_date, 'http', 20, $2::uuid),
			       ('report:' || $2::text || ':1', '', $1, current_date, 'reported', 700, $2::uuid),
			       ('report:' || $2::text || ':2', '', $1, current_date, 'reported', 50, $2::uuid)
			ON CONFLICT (idempotency_key) DO UPDATE SET compute_cost_microusd = EXCLUDED.compute_cost_microusd`, f.project, run.ID)
		w := &warehouse{}
		require.NoError(t, f.exporter(t, w, 0).ExportPending(f.ctx))

		require.Len(t, w.runs, 1)
		row := w.runs[0]
		assert.Equal(t, run.ID, row.RunID)
		assert.Equal(t, f.project, row.ProjectID)
		assert.EqualValues(t, 1500, row.QueueWaitMs)
		assert.EqualValues(t, 500, row.DurationMs)
		assert.EqualValues(t, 20, row.ComputeCostMicrousd)
		assert.EqualValues(t, 750, row.CostMicrousd)
	})

	t.Run("EVT-218 a second export of a finished run writes no second row", func(t *testing.T) {
		f := newOutboxFixture(t)
		run := f.completedRun(t, f.job, domain.RunEvent{Type: domain.EventLog, Level: "info", Message: "a"})
		w := &warehouse{}
		relay := f.exporter(t, w, 0)
		require.NoError(t, relay.ExportPending(f.ctx))
		require.Len(t, w.runs, 1)
		timeline := len(w.events)

		require.NoError(t, relay.Drain(f.ctx))
		require.NoError(t, relay.ExportPending(f.ctx))
		require.NoError(t, f.exporter(t, w, 0).ExportPending(f.ctx), "a successor relay")

		require.Len(t, w.runs, 1)
		assert.Equal(t, run.ID, w.runs[0].RunID)
		assert.Len(t, w.events, timeline)
	})

	t.Run("EVT-216 every timeline event is exported once, in pages", func(t *testing.T) {
		f := newOutboxFixture(t)
		first := f.completedRun(t, f.job,
			domain.RunEvent{Type: domain.EventLog, Level: "info", Message: "card 4111", Data: json.RawMessage(`{"token":"s3cret"}`)},
			domain.RunEvent{Type: domain.EventLog, Level: "error", Message: "endpoint returned 500"})
		second := f.completedRun(t, f.job)
		running := testutil.MustCreateRun(t, f.ctx, f.queries, f.job, nil)
		require.NoError(t, f.queries.UpdateRunStatus(f.ctx, running.ID, running.Status, domain.RunStateRunning, nil))

		w := &warehouse{}
		require.NoError(t, f.exporter(t, w, 2).ExportPending(f.ctx))

		assert.ElementsMatch(t, f.timelineIDs(t, first.ID, second.ID), w.eventIDs(), "a run still going is not exported")
		assert.Len(t, w.runs, 2)
		assert.Zero(t, f.unexported(t))
		for _, event := range w.events {
			assert.Equal(t, f.project, event.ProjectID)
			assert.Equal(t, f.job.ID, event.JobID)
			assert.Equal(t, "{}", event.Metadata, "event data is not read, so it cannot leave the database")
			assert.NotContains(t, event.Message, "4111", "only an error's message is read")
		}
		assert.True(t, slices.ContainsFunc(w.events, func(e clickhouse.RunEventRecord) bool {
			return e.Level == "error" && e.Message == "endpoint returned 500"
		}), "the failure reason analytics reads come from error events")
	})

	t.Run("EVT-038 a forged run id takes no timeline or cost from another project", func(t *testing.T) {
		f := newOutboxFixture(t)
		other, otherJob := f.newProject(t, "b")
		victim := f.completedRun(t, otherJob)
		f.exec(t, `
			INSERT INTO billing_cost_events (idempotency_key, org_id, project_id, period_date, dispatch_mode, compute_cost_microusd, run_id)
			VALUES ('forged-cost', '', $1, current_date, 'http', 20, $2::uuid)`, other, victim.ID)
		f.clearOutbox(t)
		f.exec(t, `
			INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
			VALUES ($1, 'run.state_changed', 'run', $2::text, jsonb_build_object('run_id', $2::text, 'state', 'completed'))`,
			f.project, victim.ID)

		w := &warehouse{}
		require.NoError(t, f.exporter(t, w, 0).ExportPending(f.ctx))

		assert.Empty(t, w.events)
		require.Len(t, w.runs, 1)
		assert.Equal(t, f.project, w.runs[0].ProjectID)
		assert.Zero(t, w.runs[0].ComputeCostMicrousd)
	})

	t.Run("EVT-224 an outage between pages leaves the batch to be exported again", func(t *testing.T) {
		f := newOutboxFixture(t)
		run := f.completedRun(t, f.job, domain.RunEvent{Type: domain.EventLog, Level: "info", Message: "a"})
		// The first insert is the run row, the second the first page, the third fails.
		w := &warehouse{outage: 3}
		relay := f.exporter(t, w, 2)

		require.Error(t, relay.ExportPending(f.ctx))
		assert.Positive(t, f.unexported(t))
		require.NoError(t, relay.ExportPending(f.ctx))

		assert.Zero(t, f.unexported(t))
		assert.ElementsMatch(t, f.timelineIDs(t, run.ID), w.eventIDs(), "the page that was in is not in twice")
		assert.Zero(t, f.count(t, `SELECT count(*) FROM event_export_dead`))
	})

	t.Run("EVT-226 a refused timeline is set aside and the others are exported", func(t *testing.T) {
		f := newOutboxFixture(t)
		bad := f.completedRun(t, f.job)
		good := f.completedRun(t, f.job)
		w := &warehouse{refuse: bad.ID}

		require.NoError(t, f.exporter(t, w, 0).ExportPending(f.ctx))

		assert.ElementsMatch(t, f.timelineIDs(t, good.ID), w.eventIDs())
		assert.Zero(t, f.unexported(t))
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM event_export_dead WHERE project_id = $1 AND payload->>'run_id' = $2`, f.project, bad.ID))
	})

	t.Run("EVT-216 the export's statements do not grow with the runs of a batch", func(t *testing.T) {
		statements := func(runs int) int64 {
			f := newOutboxFixture(t)
			for range runs {
				f.completedRun(t, f.job)
			}
			f.exporter(t, &warehouse{}, 0)
			counter := &testutil.RoundTrips{}
			pool, err := eventsDB.TracedPool(f.ctx, counter)
			require.NoError(t, err)
			defer pool.Close()
			relay, _ := f.relay(t, func(c *events.Config) {
				c.Store = events.NewStore(store.New(pool))
				c.Analytics = &warehouse{}
			})
			counter.Reset()
			require.NoError(t, relay.ExportPending(f.ctx))
			return counter.Count()
		}
		assert.Equal(t, statements(1), statements(40))
	})
}

type runStatus struct {
	Type      string `json:"type"`
	RunID     string `json:"run_id"`
	JobID     string `json:"job_id"`
	ProjectID string `json:"project_id"`
	From      string `json:"from"`
	To        string `json:"to"`
	Error     string `json:"error"`
	Seq       int64  `json:"seq"`
}

func (s *relaySinks) statuses(t *testing.T, runID string) []runStatus {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []runStatus
	for _, message := range s.runStreams {
		if message.Channel != domain.RunStreamChannel(runID) {
			continue
		}
		var status runStatus
		require.NoError(t, json.Unmarshal(message.Data, &status))
		out = append(out, status)
	}
	return out
}

func TestRelayPublishesRunStatusToTheRunStream(t *testing.T) {
	t.Run("EVT-203 each state change of a run reaches its stream, in order", func(t *testing.T) {
		f := newOutboxFixture(t)
		run := testutil.MustCreateRun(t, f.ctx, f.queries, f.job, nil)
		require.NoError(t, f.queries.UpdateRunStatus(f.ctx, run.ID, run.Status, domain.RunStateRunning, nil))
		require.NoError(t, f.queries.UpdateRunStatus(f.ctx, run.ID, domain.RunStateRunning, domain.RunStateFailed,
			map[string]any{"finished_at": time.Now(), "error": "boom", "failure_reason": domain.FailureReasonJobError}))
		relay, sinks := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))

		got := sinks.statuses(t, run.ID)
		require.Len(t, got, 2)
		assert.Less(t, got[0].Seq, got[1].Seq)
		for i, want := range []runStatus{
			{From: "queued", To: "running"},
			{From: "running", To: "failed", Error: "boom"},
		} {
			want.Type, want.RunID, want.JobID, want.ProjectID = "status_change",
				publicid.Encode(domain.IDPrefixRun, run.ID), publicid.Encode(domain.IDPrefixJob, f.job.ID), f.project
			want.Seq = got[i].Seq
			assert.Equal(t, want, got[i])
		}
	})

	t.Run("EVT-205 a status carries the project of the event row, never the payload's", func(t *testing.T) {
		f := newOutboxFixture(t)
		other, otherJob := f.newProject(t, "b")
		victim := testutil.MustCreateRun(t, f.ctx, f.queries, otherJob, nil)
		f.clearOutbox(t)
		f.exec(t, `
			INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
			VALUES ($1, 'run.state_changed', 'run', $2::text,
			        jsonb_build_object('run_id', $2::text, 'project_id', $3::text, 'state', 'failed'))`,
			f.project, victim.ID, other)
		relay, sinks := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))

		got := sinks.statuses(t, victim.ID)
		require.Len(t, got, 1)
		assert.Equal(t, f.project, got[0].ProjectID, "the stream drops a status of another project")
		assert.Empty(t, got[0].Error, "the other project's run is not read")
	})
}
