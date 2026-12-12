package events

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

type cacheEntry struct {
	namespace, key string
	version        int64
}

// recordingBus keeps every invalidation published on the bus.
type recordingBus struct{ entries []cacheEntry }

func (b *recordingBus) PublishInvalidations(_ context.Context, stale []domain.CacheInvalidation) error {
	for _, entry := range stale {
		b.entries = append(b.entries, cacheEntry{entry.Namespace, entry.Key, entry.Version})
	}
	return nil
}

// entryBarrier keeps every barrier written.
type entryBarrier struct{ entries []cacheEntry }

func (b *entryBarrier) WriteBarrier(_ context.Context, namespace, key string, version int64) error {
	b.entries = append(b.entries, cacheEntry{namespace, key, version})
	return nil
}

func TestRelayCacheEntries(t *testing.T) {
	t.Parallel()
	project := testutil.ID("cache-entry-project")
	at := time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)
	event := func(topic, payload string) store.OutboxEvent {
		return store.OutboxEvent{
			ID: uuid.Must(uuid.NewV7()).String(), ProjectID: project, Topic: topic,
			AggregateType: "cache", AggregateID: uuid.NewString(), Payload: json.RawMessage(payload), CreatedAt: at,
		}
	}

	for _, tc := range []struct {
		name, topic, payload string
		want                 *cacheEntry
		clocked              bool
	}{
		{name: "an API key", topic: "cache.api_key", payload: `{"key_hash":"h","version":3}`, want: &cacheEntry{"authn_keys", "h", 3}},
		{name: "a project role", topic: "cache.project_role", payload: `{"project_id":"p","version":5}`, want: &cacheEntry{"permission_project", "p", 5}},
		{name: "a member permission", topic: "cache.member_permission", payload: `{"project_id":"p","user_id":"u","version":4}`, want: &cacheEntry{"permission", "p\x00u", 4}, clocked: true},
		{name: "a project quota with no version", topic: "cache.project_quota", payload: `{"project_id":"p"}`, want: &cacheEntry{"quota", "p", at.UnixNano()}},
		{name: "a job", topic: "cache.job", payload: `{"id":"j","version":7}`, want: &cacheEntry{"worker_job", "j", 7}},
		{name: "a job dependency", topic: "cache.job_dependency", payload: `{"job_id":"j","version":-1}`, want: &cacheEntry{"api_job_dependencies", "j\x001000\x00", at.UnixNano()}},
		{name: "a suspended project", topic: "project.suspended", payload: `not read`, want: &cacheEntry{domain.ProjectStateCacheNamespace, project, at.UnixNano()}},
		{name: "a member without a user", topic: "cache.member_permission", payload: `{"project_id":"p"}`},
		{name: "an unreadable payload", topic: "cache.job", payload: `[1]`},
		{name: "an unknown aggregate", topic: "cache.unknown", payload: `{"id":"j"}`},
		{name: "another topic", topic: "project.settings_updated", payload: `{"id":"j"}`},
	} {
		t.Run("EVT-295 the barrier and the bus message name one entry for "+tc.name, func(t *testing.T) {
			t.Parallel()
			memory := newRelayMemory()
			memory.events = []store.OutboxEvent{event(tc.topic, tc.payload)}
			bus, barrier := &recordingBus{}, &entryBarrier{}
			relay, _ := newTestRelay(t, memory, func(c *Config) { c.Cache, c.Barrier = bus, barrier })
			before := time.Now().UnixNano()

			require.NoError(t, relay.Drain(t.Context()))

			if tc.want == nil {
				assert.Empty(t, bus.entries)
				assert.Empty(t, barrier.entries)
				return
			}
			assert.Equal(t, []cacheEntry{*tc.want}, bus.entries)
			require.Len(t, barrier.entries, 1)
			written := barrier.entries[0]
			if tc.clocked {
				assert.GreaterOrEqual(t, written.version, before, "a clocked barrier is as new as the change")
				written.version = tc.want.version
			}
			assert.Equal(t, *tc.want, written)
		})
	}
}
