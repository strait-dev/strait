package events

import (
	"encoding/json"
	"errors"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type relayDrain struct{ entries []domain.AuditEvent }

func (d *relayDrain) Enqueue(entry domain.AuditEvent) { d.entries = append(d.entries, entry) }

// relayRecordEvent is the row an append publishes.
func relayRecordEvent(t *testing.T, seq int, projectID, entryID string) store.OutboxEvent {
	t.Helper()
	payload, err := json.Marshal(store.RecordAppended{EntryID: entryID, Seq: int64(seq)})
	require.NoError(t, err)
	return store.OutboxEvent{
		Seq:           int64(seq),
		ID:            uuid.Must(uuid.NewV7()).String(),
		ProjectID:     projectID,
		Topic:         store.RecordAppendedTopic,
		AggregateType: "record",
		AggregateID:   projectID,
		Payload:       payload,
	}
}

func TestRelayForwardsRecordEntries(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-drain-project")
	other := testutil.ID("relay-drain-other")
	own := testutil.ID("relay-drain-entry")
	foreign := testutil.ID("relay-drain-foreign")
	platform := testutil.ID("relay-drain-platform")

	newMemory := func(t *testing.T) *relayMemory {
		t.Helper()
		memory := newRelayMemory()
		memory.entries = []domain.AuditEvent{
			{ID: own, ProjectID: project, Seq: 1},
			{ID: foreign, ProjectID: other, Seq: 1},
			{ID: platform, Seq: 1},
		}
		memory.events = []store.OutboxEvent{
			relayRecordEvent(t, 1, project, own),
			relayRecordEvent(t, 2, project, foreign),
			relayRecordEvent(t, 3, uuid.Nil.String(), platform),
		}
		return memory
	}

	t.Run("REC-106 a published entry reaches the log drain", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		drain := &relayDrain{}
		relay, _ := newTestRelay(t, memory, func(cfg *Config) { cfg.Drain = drain })

		require.NoError(t, relay.Drain(t.Context()))

		forwarded := make([]string, 0, len(drain.entries))
		for _, entry := range drain.entries {
			forwarded = append(forwarded, entry.ID)
		}
		assert.Equal(t, []string{own, platform}, forwarded,
			"an event must not forward another project's entry")
		assert.Len(t, memory.published, 3)
	})

	t.Run("REC-106 a pass that rolls back sends nothing", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		memory.fail["mark"] = errors.New("commit failed")
		drain := &relayDrain{}
		relay, _ := newTestRelay(t, memory, func(cfg *Config) { cfg.Drain = drain })

		require.Error(t, relay.Drain(t.Context()))
		assert.Empty(t, drain.entries)

		delete(memory.fail, "mark")
		require.NoError(t, relay.Drain(t.Context()))
		assert.Len(t, drain.entries, 2, "each entry is sent once")
	})

	t.Run("REC-106 entries stay queued while they cannot be read", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		memory.fail["entries"] = errors.New("database down")
		drain := &relayDrain{}
		relay, _ := newTestRelay(t, memory, func(cfg *Config) { cfg.Drain = drain })

		require.Error(t, relay.Drain(t.Context()))
		assert.Empty(t, drain.entries)
		assert.Empty(t, memory.published, "the pass must roll back so a later one forwards the entries")
	})
}
