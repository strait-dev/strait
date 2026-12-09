//go:build integration

package record_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/sourcegraph/conc/pool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAppend_REC048(t *testing.T) {
	project := testutil.ID("record-append")

	t.Run("REC-002 the first entry starts the chain from the genesis hash", func(t *testing.T) {
		f := newRecordFixture(t)

		first := f.append(t, project, 1)[0]
		assert.EqualValues(t, 1, first.Seq)
		assert.Equal(t, store.ZeroHash, first.PreviousHash)
		head, err := f.queries.GetRecordHead(f.ctx, projectScope(t, project))
		require.NoError(t, err)
		assert.Equal(t, store.RecordHead{Seq: 1, Hash: first.EntryHash}, head)
		f.requireValid(t, project, 1)
	})

	t.Run("REC-001 the next entry takes the next seq and links to the one before", func(t *testing.T) {
		f := newRecordFixture(t)
		entries := f.append(t, project, 2)

		assert.EqualValues(t, 2, entries[1].Seq)
		assert.Equal(t, entries[0].EntryHash, entries[1].PreviousHash)
		assert.NotEmpty(t, entries[1].Signature)
		head, err := f.queries.GetRecordHead(f.ctx, projectScope(t, project))
		require.NoError(t, err)
		assert.Equal(t, store.RecordHead{Seq: 2, Hash: entries[1].EntryHash}, head)
		assert.Equal(t, 2, f.count(t,
			`SELECT count(*) FROM event_outbox WHERE topic = $1 AND project_id = $2`, store.RecordAppendedTopic, project))
	})

	t.Run("REC-006 an entry whose transaction rolls back leaves no gap", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, project, 2)
		abort := errors.New("the change failed")

		err := f.queries.WithTxQueries(f.ctx, func(tx *store.Queries) error {
			if err := tx.AppendAuditEvents(f.ctx, &domain.AuditEvent{ProjectID: project, Action: domain.AuditActionJobCreated, ResourceType: "job"}); err != nil {
				return err
			}
			return abort
		})
		require.ErrorIs(t, err, abort)

		assert.Equal(t, 2, f.count(t, `SELECT count(*) FROM record_entries WHERE project_id = $1`, project))
		assert.Equal(t, 2, f.count(t, `SELECT count(*) FROM event_outbox WHERE topic = $1`, store.RecordAppendedTopic))
		next := f.append(t, project, 1)[0]
		assert.EqualValues(t, 3, next.Seq)
		f.requireValid(t, project, 3)
	})

	t.Run("REC-005 200 appends at once give one dense chain", func(t *testing.T) {
		f := newRecordFixture(t)
		const appends = 200
		scope := projectScope(t, project)
		writers := pool.New().WithErrors()
		for i := range appends {
			writers.Go(func() error { return f.log.Append(f.ctx, scope, newEntry(i)) })
		}
		require.NoError(t, writers.Wait())

		f.requireValid(t, project, appends)
		entries := f.entries(t, project)
		require.Len(t, entries, appends)
		previous := store.ZeroHash
		for i, entry := range entries {
			require.EqualValues(t, i+1, entry.Seq)
			require.Equal(t, previous, entry.PreviousHash)
			previous = entry.EntryHash
		}
	})

	t.Run("REC-007 project and environment entries share the project's chain", func(t *testing.T) {
		f := newRecordFixture(t)
		environment := testutil.ID("record-environment")
		scope := projectScope(t, project)
		for _, env := range []string{"", environment, ""} {
			ev := newEntry(0)
			ev.EnvironmentID = env
			require.NoError(t, f.log.Append(f.ctx, scope, ev))
		}

		entries := f.entries(t, project)
		require.Len(t, entries, 3)
		assert.Equal(t, []string{"", environment, ""},
			[]string{entries[0].EnvironmentID, entries[1].EnvironmentID, entries[2].EnvironmentID})
		assert.Equal(t, []int64{1, 2, 3}, []int64{entries[0].Seq, entries[1].Seq, entries[2].Seq})
		f.requireValid(t, project, 3)
	})

	t.Run("REC-003 every audit action verifies on one chain", func(t *testing.T) {
		f := newRecordFixture(t)
		actions := domain.KnownAuditActions()
		for _, action := range actions {
			require.NoError(t, f.log.Append(f.ctx, projectScope(t, project), &domain.AuditEvent{
				ActorID: "user:record-test", ActorType: "user", Action: action,
				ResourceType: "probe", Details: json.RawMessage(`{"probe":true}`),
			}))
		}
		f.requireValid(t, project, len(actions))
	})

	t.Run("REC-004 interleaved projects keep separate chains", func(t *testing.T) {
		f := newRecordFixture(t)
		other := testutil.ID("record-append-other")
		for range 5 {
			f.append(t, project, 1)
			f.append(t, other, 1)
		}

		f.requireValid(t, project, 5)
		f.requireValid(t, other, 5)
		for _, entry := range f.entries(t, other) {
			assert.Equal(t, other, entry.ProjectID)
		}
	})

	t.Run("REC-009 forensic fields are stored and covered by the hash", func(t *testing.T) {
		for _, column := range []string{"remote_ip", "user_agent", "request_id", "trace_id"} {
			t.Run(column, func(t *testing.T) {
				f := newRecordFixture(t)
				ev := newEntry(0)
				ev.RemoteIP, ev.UserAgent, ev.RequestID, ev.TraceID = "203.0.113.7", "agent/1", "req-1", "trace-1"
				require.NoError(t, f.log.Append(f.ctx, projectScope(t, project), ev))

				got := f.entries(t, project)[0]
				assert.Equal(t, []string{"203.0.113.7", "agent/1", "req-1", "trace-1"},
					[]string{got.RemoteIP, got.UserAgent, got.RequestID, got.TraceID})
				f.requireValid(t, project, 1)

				f.exec(t, `UPDATE record_entries SET `+column+` = 'changed' WHERE id = $1`, ev.ID)
				assert.False(t, f.verify(t, project).Valid)
			})
		}
		t.Run("schema_version", func(t *testing.T) {
			f := newRecordFixture(t)
			entry := f.append(t, project, 1)[0]
			f.exec(t, `UPDATE record_entries SET schema_version = schema_version + 1 WHERE id = $1`, entry.ID)
			assert.False(t, f.verify(t, project).Valid)
		})
	})

	t.Run("REC-010 an entry with no forensic fields stores the defaults and verifies", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, project, 1)

		got := f.entries(t, project)[0]
		assert.Empty(t, got.RemoteIP+got.UserAgent+got.RequestID+got.TraceID)
		assert.Equal(t, domain.AuditEventSchemaVersionCurrent, got.SchemaVersion)
		f.requireValid(t, project, 1)
	})

	t.Run("REC-008 an oversize entry keeps the marker and the full hash, and verifies", func(t *testing.T) {
		f := newRecordFixture(t)
		ev := newEntry(0)
		ev.Details = json.RawMessage(`{"v":"` + strings.Repeat("a", store.RecordDataCapBytes) + `"}`)
		require.NoError(t, f.log.Append(f.ctx, projectScope(t, project), ev))

		var marker map[string]any
		require.NoError(t, json.Unmarshal(ev.Details, &marker))
		assert.Equal(t, true, marker["_truncated"])
		assert.Equal(t, marker["full_sha256"], ev.DataHash)
		f.requireValid(t, project, 1)
	})

	t.Run("data the database rewrites still verifies", func(t *testing.T) {
		f := newRecordFixture(t)
		ev := newEntry(0)
		ev.Details = json.RawMessage(`{ "z":1.0, "a":9007199254740993, "u":"é", "n":{"b":2,"a":1e2} }`)
		require.NoError(t, f.log.Append(f.ctx, projectScope(t, project), ev))
		f.requireValid(t, project, 1)
	})
}
