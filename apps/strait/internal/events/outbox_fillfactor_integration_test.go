//go:build integration

package events_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// DB-056: the outbox partitions leave room on a page for the two versions each
// row gets, the publication mark and the export mark, so a mark is written on the
// page of the row.
func TestDB056OutboxPartitionsLeaveRoomForMarks(t *testing.T) {
	ctx := context.Background()
	// The function every later partition is made with.
	_, err := eventsDB.Pool.Exec(ctx, `SELECT event_outbox_add_partition('2099-01-01'::date,
		'ffffffff-ffff-7fff-bfff-ffffffffff00', 'ffffffff-ffff-7fff-bfff-ffffffffff01')`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = eventsDB.Pool.Exec(context.Background(), `DROP TABLE IF EXISTS event_outbox_p20990101`)
	})

	rows, err := eventsDB.Pool.Query(ctx, `
		SELECT c.relname, c.reloptions
		FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
		WHERE i.inhparent = 'event_outbox'::regclass`)
	require.NoError(t, err)
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var name string
		var options []string
		require.NoError(t, rows.Scan(&name, &options))
		assert.Subset(t, options, []string{"fillfactor=50", "autovacuum_vacuum_scale_factor=0.02"}, name)
		seen++
	}
	require.NoError(t, rows.Err())
	assert.Positive(t, seen)
}
