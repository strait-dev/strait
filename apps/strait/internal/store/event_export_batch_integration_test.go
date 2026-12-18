//go:build integration

package store_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// The export sends a batch again under the id stored here, so an open batch must
// not change and a closed one must leave the place of the next.
func TestExportBatchOnPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	mustClean(t, ctx)
	q := mustStore(t)
	system := store.NewSystemScope("test")
	first, second, row := newID(), newID(), newID()
	cursor := store.OutboxRunEvent{RunID: newID(), ID: row, CreatedAt: time.Now().UTC().Truncate(time.Microsecond)}

	read := func(t *testing.T) store.ExportBatch {
		t.Helper()
		batch, err := q.ReadExportBatch(ctx, system)
		require.NoError(t, err)
		batch.OpenedAt, batch.Cursor.CreatedAt = batch.OpenedAt.UTC(), batch.Cursor.CreatedAt.UTC()
		return batch
	}

	testutil.AssertEqual(t, read(t).EventIDs, []string(nil))
	open, err := q.OpenExportBatch(ctx, system, store.ExportBatch{Kind: store.ExportBatchEvents, EventIDs: []string{first, second}})
	require.NoError(t, err)

	t.Run("EVT-045 DUR-069 an open batch reads back as it was written and cannot be replaced", func(t *testing.T) {
		got := read(t)
		assert.Equal(t, open.ID, got.ID)
		assert.True(t, open.OpenedAt.Equal(got.OpenedAt))
		assert.WithinDuration(t, time.Now(), got.OpenedAt, time.Minute)
		assert.Equal(t, []string{first, second}, got.EventIDs)
		assert.Empty(t, got.SplitTables)

		_, err := q.OpenExportBatch(ctx, system, store.ExportBatch{Kind: store.ExportBatchEvents, EventIDs: []string{second}})
		require.Error(t, err)
		testutil.AssertEqual(t, read(t), got)
	})

	t.Run("EVT-045 only the open batch is split or closed", func(t *testing.T) {
		require.Error(t, q.SplitExportBatch(ctx, system, newID(), "run_analytics"))
		require.Error(t, q.CloseExportBatch(ctx, system, newID(), nil))
		require.NoError(t, q.SplitExportBatch(ctx, system, open.ID, "run_analytics"))
		assert.Equal(t, []string{"run_analytics"}, read(t).SplitTables)
	})

	t.Run("DUR-069 a closed batch leaves the place of the next one, and the last one leaves nothing", func(t *testing.T) {
		require.NoError(t, q.CloseExportBatch(ctx, system, open.ID, []string{second}))
		left := read(t)
		assert.Empty(t, left.ID)
		assert.Equal(t, store.ExportBatchTimeline, left.Kind)
		assert.Equal(t, []string{second}, left.EventIDs)
		assert.Empty(t, left.SplitTables)
		assert.Empty(t, left.Cursor.RunID)

		page, err := q.OpenExportBatch(ctx, system, store.ExportBatch{
			Kind: store.ExportBatchTimeline, EventIDs: left.EventIDs, RowIDs: []string{row}, Cursor: cursor,
		})
		require.NoError(t, err)
		assert.NotEqual(t, open.ID, page.ID)
		assert.Equal(t, []string{row}, read(t).RowIDs)
		require.NoError(t, q.CloseExportBatch(ctx, system, page.ID, []string{second}))
		next := read(t)
		testutil.AssertEqual(t, next.Cursor, cursor)
		assert.Empty(t, next.RowIDs)

		last, err := q.OpenExportBatch(ctx, system, store.ExportBatch{Kind: store.ExportBatchTimeline, EventIDs: left.EventIDs, Last: true})
		require.NoError(t, err)
		assert.True(t, read(t).Last)
		require.NoError(t, q.CloseExportBatch(ctx, system, last.ID, nil))
		testutil.AssertEqual(t, read(t).EventIDs, []string(nil))
	})

	t.Run("DUR-069 a page is read again by its rows, without one written since", func(t *testing.T) {
		job := baseJob(newID(), testutil.ID("project-export-batch"))
		require.NoError(t, q.CreateJob(ctx, job))
		run := mustCreateRun(t, ctx, q, job)
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO run_events (run_id, type, level, message)
			SELECT $1::uuid, 'log', l, 'card 4111' FROM unnest(ARRAY['info', 'error', 'info']) l`, run.ID)
		require.NoError(t, err)
		page, err := q.ListOutboxRunEvents(ctx, system, []string{run.ID}, store.OutboxRunEvent{}, 2)
		require.NoError(t, err)
		require.Len(t, page, 2)

		ids := []string{page[1].ID, page[0].ID, newID()}
		again, err := q.ListExportBatchRunEvents(ctx, system, ids)
		require.NoError(t, err)
		testutil.AssertEqual(t, again, page)
	})

	t.Run("EVT-216 an event is listed until it is marked, and not above the version asked for", func(t *testing.T) {
		project := testutil.ID("project-export-batch")
		var ids []string
		for range 3 {
			ids = append(ids, newID())
			_, err := testDB.Pool.Exec(ctx, `INSERT INTO event_outbox (id, project_id, topic, aggregate_type, aggregate_id, payload, published_at)
				VALUES ($1, $2, 'run.created', 'run', 'r', '{}', now())`, ids[len(ids)-1], project)
			require.NoError(t, err)
		}
		_, err := testDB.Pool.Exec(ctx, `UPDATE event_outbox SET version = 2 WHERE id = $1`, ids[1])
		require.NoError(t, err)
		require.NoError(t, q.MarkOutboxExported(ctx, system, ids[2:]))

		listed, err := q.ListUnexportedOutboxEvents(ctx, system, 1, 1000)
		require.NoError(t, err)
		assert.Equal(t, 1, countIn(listed, ids))
		both, err := q.ListExportBatchEvents(ctx, system, ids)
		require.NoError(t, err)
		require.Len(t, both, 2)
		assert.Equal(t, ids[:2], []string{both[0].ID, both[1].ID}, "a batch lists a newer event so the relay can refuse it")
	})
}

func countIn(events []store.OutboxEvent, ids []string) int {
	n := 0
	for _, event := range events {
		if slices.Contains(ids, event.ID) {
			n++
		}
	}
	return n
}
