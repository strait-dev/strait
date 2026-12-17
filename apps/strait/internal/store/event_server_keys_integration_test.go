//go:build integration

package store_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A send by prefix never reaches a key of the server, whatever the prefix: an
// event there would end the wait of a run for its child before the child ended.
func TestSendPrefixEventsLeavesServerKeys(t *testing.T) {
	t.Run("EVT-355 a send by prefix never reaches a key of the server", func(t *testing.T) {
		k := newRunKinds(t)
		ctx := t.Context()
		now := time.Now()
		parent := k.insert(t, "job", "", time.Minute, domain.RunStateWaiting)[domain.RunStateWaiting]
		other := k.insert(t, "job", "", time.Minute, domain.RunStateWaiting)[domain.RunStateWaiting]
		child := k.insert(t, "job", parent, time.Minute, domain.RunStateRunning)[domain.RunStateRunning]
		mustCreateJobRunEventTrigger(t, ctx, k.q, k.project, parent, "waiting", domain.SpawnAwaitEventKeyPrefix+child, now, nil, nil)
		mustCreateJobRunEventTrigger(t, ctx, k.q, k.project, other, "waiting", "spawn-order", now, nil, nil)

		for _, prefix := range []string{"spawn", "spawn-await", ""} {
			result, err := k.q.SendPrefixEvents(ctx, k.scope, prefix, "", &domain.KeyEvent{
				Reach: domain.EventReach{AnyEnvironment: true, Jobs: true}, SentBy: "test",
			})
			require.NoError(t, err, prefix)
			sent := result.Sent
			want := int64(1)
			if prefix == "spawn-await" {
				want = 0
			}
			assert.Equal(t, want, sent, prefix)
		}
		var server int
		require.NoError(t, k.Pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE project_id = $1 AND starts_with(event_key, $2)`,
			k.project, domain.SpawnAwaitEventKeyPrefix).Scan(&server))
		assert.Zero(t, server)
	})
}

// A send by prefix is bounded in the keys it reaches, so a caller that sends again with the cursor of
// the answer reaches the keys past the bound, each once.
func TestSendPrefixEventsPagesThroughEveryKey(t *testing.T) {
	event := func() *domain.KeyEvent {
		return &domain.KeyEvent{Reach: domain.EventReach{AnyEnvironment: true, Jobs: true}, SentBy: "test"}
	}
	eventsOf := func(t *testing.T, k *runKinds) map[string]int {
		t.Helper()
		rows, err := k.Pool.Query(t.Context(), `SELECT event_key, count(*) FROM events WHERE project_id = $1 GROUP BY event_key`, k.project)
		require.NoError(t, err)
		defer rows.Close()
		got := map[string]int{}
		for rows.Next() {
			var key string
			var n int
			require.NoError(t, rows.Scan(&key, &n))
			got[key] = n
		}
		require.NoError(t, rows.Err())
		return got
	}

	t.Run("EVT-357 sends with the cursor reach every key once and say when none is left", func(t *testing.T) {
		k := newRunKinds(t)
		ctx := t.Context()
		now := time.Now()
		for _, key := range []string{"batch-e", "batch-a", "batch-c", "batch-b", "batch-d"} {
			run := k.insert(t, "job", "", time.Minute, domain.RunStateWaiting)[domain.RunStateWaiting]
			mustCreateJobRunEventTrigger(t, ctx, k.q, k.project, run, "waiting", key, now, nil, nil)
		}

		var pages []store.PrefixSend
		after := ""
		for range 10 {
			page, err := store.SendPrefixEventsLimitedForTest(ctx, k.q, k.scope, "batch-", after, event(), 2)
			require.NoError(t, err)
			pages = append(pages, page)
			if !page.More {
				break
			}
			after = page.Next
		}
		assert.Equal(t, []store.PrefixSend{
			{Sent: 2, More: true, Next: "batch-b"},
			{Sent: 2, More: true, Next: "batch-d"},
			{Sent: 1},
		}, pages)
		assert.Equal(t, map[string]int{"batch-a": 1, "batch-b": 1, "batch-c": 1, "batch-d": 1, "batch-e": 1}, eventsOf(t, k),
			"every key got one event and none got two")
	})

	t.Run("EVT-357 a send that reaches exactly the bound has no more", func(t *testing.T) {
		k := newRunKinds(t)
		ctx := t.Context()
		now := time.Now()
		for _, key := range []string{"exact-a", "exact-b"} {
			run := k.insert(t, "job", "", time.Minute, domain.RunStateWaiting)[domain.RunStateWaiting]
			mustCreateJobRunEventTrigger(t, ctx, k.q, k.project, run, "waiting", key, now, nil, nil)
		}
		page, err := store.SendPrefixEventsLimitedForTest(ctx, k.q, k.scope, "exact-", "", event(), 2)
		require.NoError(t, err)
		assert.Equal(t, store.PrefixSend{Sent: 2}, page)
		page, err = store.SendPrefixEventsLimitedForTest(ctx, k.q, k.scope, "exact-", "exact-b", event(), 2)
		require.NoError(t, err)
		assert.Equal(t, store.PrefixSend{}, page, "a cursor at the last key reaches nothing")
	})
}
