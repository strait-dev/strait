package events

import (
	"context"
	"encoding/json"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

// LogDrain receives the new Record entries of a pass that committed. The relay delivers
// nothing while Enqueue runs, so it may wait for room only a short, bounded time: the
// drain owns its buffering, retries and drops.
type LogDrain interface {
	Enqueue(ctx context.Context, entries ...domain.AuditEvent)
}

// announces returns the Record entries an event hands the log drain. The chain is
// the event's project, never one read from its payload.
func (r *Relay) announces(event store.OutboxEvent) (store.RecordRange, bool) {
	if r.cfg.Drain == nil || event.Topic != store.RecordAppendedTopic {
		return store.RecordRange{}, false
	}
	var appended store.RecordAppended
	if err := json.Unmarshal(event.Payload, &appended); err != nil {
		return store.RecordRange{}, false
	}
	first, last, ok := appended.Range()
	return store.RecordRange{ProjectID: event.ProjectID, FirstSeq: first, LastSeq: last}, ok
}

// announcedEntries reads the announced entries, in chain order within each
// project. The pass hands them to the drain once it has committed, so a pass that
// rolls back sends nothing.
func announcedEntries(ctx context.Context, tx Store, announced []store.RecordRange) ([]domain.AuditEvent, error) {
	if len(announced) == 0 {
		return nil, nil
	}
	entries, err := tx.ListRecordRanges(ctx, relayScope, announced)
	if err != nil {
		return nil, fmt.Errorf("load record entries to forward: %w", err)
	}
	return entries, nil
}
