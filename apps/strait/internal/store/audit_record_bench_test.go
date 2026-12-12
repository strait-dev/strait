package store

import (
	"encoding/json"
	"testing"

	"strait/internal/domain"
)

// relayEventDetails is the shape of the details the outbox relay records for a
// run event: ids, a state, and short text, with nothing that looks like a secret.
var relayEventDetails = json.RawMessage(`{
	"run_id": "0198f4c2-7b1e-7c3a-9d21-5a4e8f6b1c30",
	"job_id": "0198f4c2-7a90-7e11-8b52-3c7d9e0a4f12",
	"project_id": "0198f4c1-ff00-7a02-a1b4-6d5c3e2f8a90",
	"environment_id": "0198f4c1-ff10-7b33-9c42-1a2b3c4d5e6f",
	"from_state": "queued",
	"to_state": "executing",
	"attempt": 1,
	"reason": "claimed by the executor",
	"duration_ms": 14,
	"tags": ["bench", "http"]
}`)

func benchmarkAuditEvent() *domain.AuditEvent {
	return &domain.AuditEvent{
		ProjectID:    "0198f4c1-ff00-7a02-a1b4-6d5c3e2f8a90",
		ActorType:    "system",
		ActorID:      "relay",
		Action:       "run.state_changed",
		ResourceType: "run",
		ResourceID:   "0198f4c2-7b1e-7c3a-9d21-5a4e8f6b1c30",
		Details:      relayEventDetails,
		RequestID:    "req-0198f4c2",
	}
}

// BenchmarkPrepareRecordEntry is the CPU the relay spends on one entry before it
// takes a chain's head: the entry's fields and its data made safe to store.
func BenchmarkPrepareRecordEntry(b *testing.B) {
	q := &Queries{}
	event := benchmarkAuditEvent()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := q.prepareRecordEntry(event); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkRecordEntryHash is the work done under a chain's head lock for each
// entry: the hash that links it to the one before.
func BenchmarkRecordEntryHash(b *testing.B) {
	q := &Queries{}
	entry, err := q.prepareRecordEntry(benchmarkAuditEvent())
	if err != nil {
		b.Fatal(err)
	}
	entry.Seq = 42
	entry.PrevHash = ZeroHash
	entry.CreatedAt = entry.CreatedAt.Add(1)
	b.ReportAllocs()
	for b.Loop() {
		_ = entry.hash()
	}
}
