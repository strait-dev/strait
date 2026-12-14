//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// The triggers of runs and event_triggers look for a row they care for before they do their work. The
// look must not skip a statement that has one: a lost wake leaves a run waiting for the next poll, and a
// lost event is never sent.
func TestIdleTriggers_SkipOnlyStatementsWithNothingToDo(t *testing.T) {
	ctx := context.Background()
	projectID := testutil.ID("idle-triggers")
	job := mustCreateJob(t, ctx, store.New(testDB.Pool), projectID)

	cfg, err := pgx.ParseConfig(testDB.ConnStr)
	require.NoError(t, err)
	var woken []string
	cfg.OnNotice = func(_ *pgconn.PgConn, notice *pgconn.Notice) {
		if notice.Code == "SW001" {
			woken = append(woken, notice.Message)
		}
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	defer func() { assert.NoError(t, conn.Close(ctx)) }()

	for _, tc := range []struct {
		name   string
		from   string // columns of the run before the update
		update string
		want   []string
	}{
		{"a run that ends wakes nobody", "'running', NULL, NULL", "state = 'completed'", nil},
		{"a run that is queued again", "'running', NULL, NULL", "state = 'queued'", []string{"strait_queue_wake"}},
		{"a queued run whose retry time is cleared", "'queued', now() + interval '1 hour', NULL", "next_retry_at = NULL", []string{"strait_queue_wake"}},
		{"a queued run that changes nothing else", "'queued', NULL, NULL", "priority = 5", nil},
		{"a snooze that ends soon", "'running', NULL, NULL", "state = 'waiting', next_retry_at = now()", []string{"strait_due_runs"}},
		{"a snooze that ends late", "'running', NULL, NULL", "state = 'waiting', next_retry_at = now() + interval '1 hour'", nil},
		{"a schedule moved to now", "'scheduled', NULL, now() + interval '1 hour'", "scheduled_at = now()", []string{"strait_due_runs"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The second run is over, and a change of it wakes nobody.
			moved, over := newID(), newID()
			_, err := conn.Exec(ctx, `INSERT INTO runs (id, project_id, definition_id, state, next_retry_at, scheduled_at)
				VALUES ($1, $3, $4, `+tc.from+`), ($2, $3, $4, 'completed', NULL, NULL)`, moved, over, projectID, job.ID)
			require.NoError(t, err)
			woken = nil
			_, err = conn.Exec(ctx, `UPDATE runs SET `+tc.update+` WHERE id = $1`, moved)
			require.NoError(t, err)
			assert.Equal(t, tc.want, woken)

			_, err = conn.Exec(ctx, `UPDATE runs SET priority = 1 WHERE id = $1`, over)
			require.NoError(t, err)
			assert.Equal(t, tc.want, woken, "a statement on a finished run")
		})
	}

	t.Run("each change of an event trigger is captured once", func(t *testing.T) {
		id := newID()
		topics := func() []string {
			rows, err := conn.Query(ctx, `SELECT topic FROM event_outbox WHERE aggregate_id = $1 ORDER BY seq`, id)
			require.NoError(t, err)
			got, err := pgx.CollectRows(rows, pgx.RowTo[string])
			require.NoError(t, err)
			return got
		}
		exec := func(sql string) {
			_, err := conn.Exec(ctx, sql, id)
			require.NoError(t, err)
		}
		_, err := conn.Exec(ctx, `INSERT INTO event_triggers (id, event_key, project_id, source_type, expires_at)
			VALUES ($1, $1, $2, 'job_run', now() + interval '1 hour')`, id, projectID)
		require.NoError(t, err)
		exec(`UPDATE event_triggers SET status = 'received' WHERE id = $1 AND status = 'canceled'`)
		exec(`UPDATE event_triggers SET error = 'same status' WHERE id = $1`)
		assert.Equal(t, []string{"event_trigger.created"}, topics())
		exec(`UPDATE event_triggers SET status = 'received' WHERE id = $1`)
		exec(`DELETE FROM event_triggers WHERE id = $1`)
		assert.Equal(t, []string{"event_trigger.created", "event_trigger.state_changed", "event_trigger.deleted"}, topics())
	})
}
