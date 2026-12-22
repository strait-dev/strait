package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

type relayDrain struct{ entries []domain.AuditEvent }

func (d *relayDrain) Enqueue(_ context.Context, entries ...domain.AuditEvent) {
	d.entries = append(d.entries, entries...)
}

// relayRecordEvent is the row an append of the entries first through last
// publishes.
func relayRecordEvent(t *testing.T, seq int, projectID string, first, last int) store.OutboxEvent {
	t.Helper()
	payload, err := json.Marshal(store.RecordAppended{FirstSeq: int64(first), LastSeq: int64(last)})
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

func forwardedIDs(drain *relayDrain) []string {
	ids := make([]string, 0, len(drain.entries))
	for i := range drain.entries {
		entry := drain.entries[i]
		ids = append(ids, entry.ID)
	}
	return ids
}

func TestRelayForwardsRecordEntries(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-drain-project")
	other := testutil.ID("relay-drain-other")
	first := testutil.ID("relay-drain-first")
	second := testutil.ID("relay-drain-second")
	foreign := testutil.ID("relay-drain-foreign")
	platform := testutil.ID("relay-drain-platform")

	newMemory := func(t *testing.T) *relayMemory {
		t.Helper()
		memory := newRelayMemory()
		memory.entries = []domain.AuditEvent{
			{ID: first, ProjectID: project, Seq: 1},
			{ID: second, ProjectID: project, Seq: 2},
			{ID: foreign, ProjectID: other, Seq: 1},
			{ID: platform, Seq: 1},
		}
		memory.events = []store.OutboxEvent{
			relayRecordEvent(t, 1, project, 1, 2),
			relayRecordEvent(t, 2, uuid.Nil.String(), 1, 1),
		}
		return memory
	}
	run := func(t *testing.T, memory *relayMemory, configure ...func(*Config)) (*Relay, *relayDrain) {
		t.Helper()
		drain := &relayDrain{}
		relay, _ := newTestRelay(t, memory, append(configure, func(cfg *Config) { cfg.Drain = drain })...)
		return relay, drain
	}

	t.Run("REC-106 the entries an event names reach the log drain", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		relay, drain := run(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, []string{first, second, platform}, forwardedIDs(drain),
			"an event forwards entries of its own chain only")
		assert.Len(t, memory.published, 2)
	})

	t.Run("REC-106 an event that names one seq is still read", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		single := relayRecordEvent(t, 1, project, 1, 1)
		single.Payload = []byte(`{"entry_id":"` + second + `","seq":2}`)
		memory.events = []store.OutboxEvent{single}
		relay, drain := run(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, []string{second}, forwardedIDs(drain))
	})

	t.Run("REC-106 a pass hands the drain no more entries than a batch", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		var want []string
		for seq := 1; seq <= 6; seq++ {
			id := testutil.ID(fmt.Sprintf("relay-drain-bounded-%d", seq))
			memory.entries = append(memory.entries, domain.AuditEvent{ID: id, ProjectID: project, Seq: int64(seq)})
			want = append(want, id)
		}
		memory.events = []store.OutboxEvent{
			relayRecordEvent(t, 1, project, 1, 2),
			relayRecordEvent(t, 2, project, 3, 4),
			relayRecordEvent(t, 3, project, 5, 6),
		}
		relay, drain := run(t, memory, func(cfg *Config) { cfg.BatchSize = 3 })

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, want, forwardedIDs(drain))
		assert.Equal(t, []int{3, 2, 1}, memory.batches, "an event over the bound waits for the next pass")
		assert.Len(t, memory.published, 3)
	})

	t.Run("REC-106 an event that names more than a batch is forwarded whole", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		memory.events = []store.OutboxEvent{relayRecordEvent(t, 1, project, 1, 2)}
		relay, drain := run(t, memory, func(cfg *Config) { cfg.BatchSize = 1 })

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, []string{first, second}, forwardedIDs(drain))
	})

	t.Run("REC-106 a pass that rolls back sends nothing", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		memory.fail["mark"] = errors.New("commit failed")
		relay, drain := run(t, memory)

		require.Error(t, relay.Drain(t.Context()))
		assert.Empty(t, drain.entries)

		delete(memory.fail, "mark")
		require.NoError(t, relay.Drain(t.Context()))
		assert.Len(t, drain.entries, 3, "each entry is sent once")
	})

	t.Run("REC-106 entries stay queued while they cannot be read", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		memory.fail["entries"] = errors.New("database down")
		relay, drain := run(t, memory)

		require.Error(t, relay.Drain(t.Context()))
		assert.Empty(t, drain.entries)
		assert.Empty(t, memory.published, "the pass must roll back so a later one forwards the entries")
	})
}

func TestRelayForwardsItsOwnEntries(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-own-project")
	run := testutil.ID("relay-own-run")

	completed := func(t *testing.T) *relayMemory {
		t.Helper()
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{relayRunEvent(t, 1, project, run, topicRunStateChanged, "completed")}
		return memory
	}

	t.Run("REC-106 an entry the pass appends reaches the drain once the pass commits", func(t *testing.T) {
		t.Parallel()
		memory := completed(t)
		drain := &relayDrain{}
		relay, _ := newTestRelay(t, memory, func(cfg *Config) { cfg.Drain = drain })

		require.NoError(t, relay.Drain(t.Context()))

		require.Len(t, memory.audits, 1)
		assert.Equal(t, []string{memory.events[0].ID}, forwardedIDs(drain))
	})

	t.Run("REC-106 a pass that rolls back sends nothing and the retry sends one", func(t *testing.T) {
		t.Parallel()
		memory := completed(t)
		memory.fail["mark"] = errors.New("commit failed")
		drain := &relayDrain{}
		relay, _ := newTestRelay(t, memory, func(cfg *Config) { cfg.Drain = drain })

		require.Error(t, relay.Drain(t.Context()))
		assert.Empty(t, drain.entries)

		delete(memory.fail, "mark")
		require.NoError(t, relay.Drain(t.Context()))
		assert.Equal(t, []string{memory.events[0].ID}, forwardedIDs(drain))
	})

	t.Run("REC-106 an event whose entry cannot be stored forwards nothing", func(t *testing.T) {
		t.Parallel()
		memory := completed(t)
		memory.refused = run
		drain := &relayDrain{}
		relay, _ := newTestRelay(t, memory, func(cfg *Config) { cfg.Drain = drain })

		require.NoError(t, relay.Drain(t.Context()))

		assert.Empty(t, drain.entries)
	})

	t.Run("REC-106 a relay without a drain appends and forwards nothing", func(t *testing.T) {
		t.Parallel()
		memory := completed(t)
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Len(t, memory.audits, 1)
	})
}
