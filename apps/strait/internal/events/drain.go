package events

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/google/uuid"
)

// LogDrain receives each new Record entry. Enqueue must not block: the drain
// owns its buffering, retries and drops.
type LogDrain interface {
	Enqueue(entry domain.AuditEvent)
}

// announcedEntries reads the Record entries the events announce, in chain order
// within each project. The pass hands them to the drain once it has committed,
// so a pass that rolls back sends nothing.
func (r *Relay) announcedEntries(ctx context.Context, tx Store, delivered []store.OutboxEvent) ([]domain.AuditEvent, error) {
	if r.cfg.Drain == nil {
		return nil, nil
	}
	projects := make(map[string]string)
	ids := make([]string, 0, len(delivered))
	for _, event := range delivered {
		if event.Topic != store.RecordAppendedTopic {
			continue
		}
		var appended store.RecordAppended
		if err := json.Unmarshal(event.Payload, &appended); err != nil || appended.EntryID == "" {
			continue
		}
		projects[appended.EntryID] = event.ProjectID
		ids = append(ids, appended.EntryID)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	entries, err := tx.ListRecordEntriesByID(ctx, relayScope, ids)
	if err != nil {
		return nil, fmt.Errorf("load record entries to forward: %w", err)
	}
	// The entry id comes out of the payload, so it is not trusted to belong to
	// the event's project. A platform entry has no project of its own.
	return slices.DeleteFunc(entries, func(entry domain.AuditEvent) bool {
		return projects[entry.ID] != cmp.Or(entry.ProjectID, uuid.Nil.String())
	}), nil
}
