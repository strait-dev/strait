package store

import (
	"encoding/hex"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func recordTestEntry() recordEntry {
	return recordEntry{
		ID: "id", ProjectID: "project", EnvironmentID: "environment", Seq: 1, Kind: recordKindAuditEvent,
		Action: "job.created", RunID: "run", ActionID: "action", SubjectType: "job", SubjectID: "subject",
		ActorType: "user", ActorID: "actor", ReasonCode: "reason", Data: `{"k": "v"}`, DataHash: "data",
		PrevHash: ZeroHash, KeyEpoch: 0, SchemaVersion: 1, RemoteIP: "ip", UserAgent: "agent",
		RequestID: "request", TraceID: "trace", CreatedAt: time.Unix(1700000000, 0).UTC(),
	}
}

func TestRecordEntryHash_BindsEveryField(t *testing.T) {
	t.Parallel()

	base := recordTestEntry()
	changes := map[string]func(*recordEntry){
		"id":             func(e *recordEntry) { e.ID += "x" },
		"project_id":     func(e *recordEntry) { e.ProjectID += "x" },
		"environment_id": func(e *recordEntry) { e.EnvironmentID += "x" },
		"seq":            func(e *recordEntry) { e.Seq++ },
		"kind":           func(e *recordEntry) { e.Kind += "x" },
		"action":         func(e *recordEntry) { e.Action += "x" },
		"run_id":         func(e *recordEntry) { e.RunID += "x" },
		"action_id":      func(e *recordEntry) { e.ActionID += "x" },
		"subject_type":   func(e *recordEntry) { e.SubjectType += "x" },
		"subject_id":     func(e *recordEntry) { e.SubjectID += "x" },
		"actor_type":     func(e *recordEntry) { e.ActorType += "x" },
		"actor_id":       func(e *recordEntry) { e.ActorID += "x" },
		"reason_code":    func(e *recordEntry) { e.ReasonCode += "x" },
		"data":           func(e *recordEntry) { e.Data += " " },
		"data_hash":      func(e *recordEntry) { e.DataHash += "x" },
		"prev_hash":      func(e *recordEntry) { e.PrevHash += "x" },
		"key_epoch":      func(e *recordEntry) { e.KeyEpoch++ },
		"schema_version": func(e *recordEntry) { e.SchemaVersion++ },
		"remote_ip":      func(e *recordEntry) { e.RemoteIP += "x" },
		"user_agent":     func(e *recordEntry) { e.UserAgent += "x" },
		"request_id":     func(e *recordEntry) { e.RequestID += "x" },
		"trace_id":       func(e *recordEntry) { e.TraceID += "x" },
		"created_at":     func(e *recordEntry) { e.CreatedAt = e.CreatedAt.Add(time.Microsecond) },
	}
	for name, change := range changes {
		changed := recordTestEntry()
		change(&changed)
		assert.NotEqual(t, base.hash(), changed.hash(), name)
	}
}

func TestRecordCanonical_LengthDelimitsFields(t *testing.T) {
	t.Parallel()

	assert.NotEqual(t,
		recordCanonical("record:v1", "a|b", "c"),
		recordCanonical("record:v1", "a", "b|c"))
	assert.NotEqual(t,
		recordCanonical("record:v1", "a\n", ""),
		recordCanonical("record:v1", "a", "\n"))
}

func TestRecordSignatures_DependOnKeyAndPosition(t *testing.T) {
	t.Parallel()

	keyA, keyB := []byte("key-a"), []byte("key-b")
	assert.NotEqual(t, recordSignature(keyA, "hash"), recordSignature(keyB, "hash"))
	assert.NotEqual(t, recordSignature(keyA, "hash"), recordSignature(keyA, "other"))

	checkpoint := recordCheckpointSignature(keyA, "project", "retention_anchor", 5, "hash")
	assert.NotEqual(t, checkpoint, recordCheckpointSignature(keyA, "other", "retention_anchor", 5, "hash"))
	assert.NotEqual(t, checkpoint, recordCheckpointSignature(keyA, "project", "verified", 5, "hash"))
	assert.NotEqual(t, checkpoint, recordCheckpointSignature(keyA, "project", "retention_anchor", 6, "hash"))
	assert.NotEqual(t, checkpoint, recordCheckpointSignature(keyB, "project", "retention_anchor", 5, "hash"))
}

func FuzzRecordEntryHash(f *testing.F) {
	f.Add("job.created", "actor", `{}`)
	f.Add("", "", "")
	f.Add("a|b", "actor\x00", "{\"k\":\"中\"}")

	f.Fuzz(func(t *testing.T, action, actorID, data string) {
		entry := recordTestEntry()
		entry.Action, entry.ActorID, entry.Data = action, actorID, data

		sum, err := hex.DecodeString(entry.hash())
		require.NoError(t, err)
		assert.Len(t, sum, 32)
		again := entry
		assert.Equal(t, entry.hash(), again.hash())
	})
}
