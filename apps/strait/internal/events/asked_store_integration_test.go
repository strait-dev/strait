//go:build integration

package events_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/store"
	"strait/internal/testutil"
)

// REC-001: the statement that creates a run saves who asked in its created event, for one run, a batch, a running
// run and a pipeline run, and adds nothing for a run nobody asked for.
func TestAsked_REC001_TheInsertOfARunSavesWhoAsked(t *testing.T) {
	f := newOutboxFixture(t)
	asked := func(action, actor string) json.RawMessage {
		raw, err := (&events.Asked{Action: action, ActorID: actor, ActorType: "user"}).Encode()
		require.NoError(t, err)
		return raw
	}
	job := func(who string, state domain.RunStateName) *domain.JobRun {
		run := &domain.JobRun{JobID: f.job.ID, ProjectID: f.project, Status: state}
		if who != "" {
			run.Asked = asked(domain.AuditActionJobBulkTriggered, who)
		}
		return run
	}
	one, running, nobody := job("one", ""), job("running", domain.RunStateRunning), job("", "")
	for _, run := range []*domain.JobRun{one, running, nobody} {
		insert, err := store.PrepareRunInsert(run)
		require.NoError(t, err)
		require.NoError(t, store.InsertRun(f.ctx, eventsDB.Pool, run, insert))
	}
	batch := []*domain.JobRun{job("first", ""), job("", ""), job("third", domain.RunStateRunning)}
	require.NoError(t, store.InsertRuns(f.ctx, eventsDB.Pool, batch))
	pipeline := testutil.MustCreatePipeline(t, f.ctx, f.queries, &testutil.PipelineOpts{ProjectID: &f.project})
	pipelineRun := &domain.PipelineRun{
		ID: domain.NewIDString(), PipelineID: pipeline.ID, ProjectID: f.project, Status: domain.WfStatusRunning,
		TriggeredBy: domain.TriggerManual, PipelineVersion: 1, Asked: asked(domain.AuditActionPipelineTriggered, "piper"),
	}
	require.NoError(t, f.queries.CreatePipelineRun(f.ctx, pipelineRun))

	relay, _ := f.relay(t)
	require.NoError(t, relay.Drain(f.ctx))
	for id, want := range map[string][2]string{
		one.ID: {"job.bulk_triggered", "one"}, running.ID: {"job.bulk_triggered", "running"},
		nobody.ID: {"run.created", "system:events"}, batch[0].ID: {"job.bulk_triggered", "first"},
		batch[1].ID: {"run.created", "system:events"}, batch[2].ID: {"job.bulk_triggered", "third"},
		pipelineRun.ID: {"pipeline.triggered", "piper"},
	} {
		var action, actor string
		require.NoError(t, eventsDB.Pool.QueryRow(f.ctx, `SELECT action, actor_id FROM record_entries
			WHERE data->>'run_id' = $1 AND data->>'change' = 'created'`, id).Scan(&action, &actor))
		assert.Equal(t, want, [2]string{action, actor})
	}
}

// REC-001: a trigger that waits in a debounce window or a batch leaves one entry that names who asked, also when it
// replaces a trigger of its key or repeats it. One whose transaction does not commit leaves none, and so does one nobody
// asked for. The trigger itself appends nothing to the Record.
func TestAsked_REC001_ATriggerThatWaitsSavesWhoAsked(t *testing.T) {
	f := newOutboxFixture(t)
	asked := func(who string) json.RawMessage {
		if who == "" {
			return nil
		}
		raw, err := (&events.Asked{
			Action: domain.AuditActionJobTriggered, ActorID: who, ActorType: "user", RemoteIP: "203.0.113.9",
			Details: map[string]any{"priority": 3, "fire_at": "a lie"},
		}).Encode()
		require.NoError(t, err)
		return raw
	}
	fireAt := time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond)
	debounce := func(q *store.Queries, who, payload string) {
		require.NoError(t, q.UpsertDebouncePending(f.ctx, &domain.DebouncePending{
			JobID: f.job.ID, ProjectID: f.project, DebounceKey: "key", Payload: json.RawMessage(payload),
			TriggeredBy: domain.TriggerDebounce, FireAt: fireAt, Asked: asked(who),
		}))
	}
	buffer := func(q *store.Queries, who string) {
		require.NoError(t, q.InsertBatchBufferItem(f.ctx, &domain.BatchBufferItem{
			JobID: f.job.ID, ProjectID: f.project, BatchKey: "batch", Payload: json.RawMessage(`{}`),
			TriggeredBy: domain.TriggerManual, Asked: asked(who),
		}))
	}
	debounce(f.queries, "first", `{"n":1}`)
	debounce(f.queries, "second", `{"n":2}`)
	debounce(f.queries, "repeat", `{"n":2}`)
	debounce(f.queries, "", `{"n":3}`)
	buffer(f.queries, "batcher")
	buffer(f.queries, "")
	rolledBack := errors.New("roll back")
	require.ErrorIs(t, f.queries.WithTxQueries(f.ctx, func(tx *store.Queries) error {
		debounce(tx, "ghost", `{"n":4}`)
		buffer(tx, "ghost")
		return rolledBack
	}), rolledBack)
	entries := func() int {
		return f.count(t, `SELECT count(*) FROM record_entries WHERE action = 'job.triggered' AND project_id = $1`, f.project)
	}
	require.Zero(t, entries(), "a trigger takes no lock of the Record")

	relay, sinks := f.relay(t)
	require.NoError(t, relay.Drain(f.ctx))
	require.NoError(t, relay.Drain(f.ctx))
	require.Equal(t, 4, entries())
	for who, waits := range map[string]string{"first": "debounced", "second": "debounced", "repeat": "debounced", "batcher": "buffered"} {
		var target, address string
		var data map[string]any
		require.NoError(t, eventsDB.Pool.QueryRow(f.ctx, `
			SELECT subject_id, remote_ip, data FROM record_entries WHERE action = 'job.triggered' AND actor_id = $1`, who).Scan(&target, &address, &data))
		assert.Equal(t, f.job.ID, target)
		assert.Equal(t, "203.0.113.9", address)
		assert.Equal(t, true, data[waits])
		assert.Equal(t, f.job.ID, data["job_id"])
		assert.InDelta(t, 3, data["priority"], 0)
		if waits == "debounced" {
			assert.Equal(t, fireAt.Format(time.RFC3339Nano), data["fire_at"], "the time of the database wins over the request")
		}
	}
	assert.Empty(t, sinks.envelopes(t), "nobody but the Record is told")
}
