//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A delivery changes status, next_retry_at or its claim on every step, so each update writes an entry
// in every index of the table it still matches. One index over the pending rows in the order they are
// due answers every read of them.
func TestWebhookDeliveriesKeepOnePendingIndex(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	const pendingIndex = "idx_webhook_deliveries_pending_claim"
	system := store.NewSystemScope("webhook-index-test")

	// A backlog in a table of deliveries that ended. All of the backlog is overdue, except the newest rows.
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO webhook_deliveries (project_id, run_id, webhook_url, status, next_retry_at, created_at)
		SELECT $1, gen_random_uuid(), 'https://h' || (g % 50) || '.example.com/hook',
		       CASE WHEN g <= 2000 THEN 'pending' ELSE 'delivered' END,
		       CASE WHEN g <= 2000 THEN now() + interval '1 minute' - g * interval '1 second' END,
		       now() - g * interval '1 second'
		FROM generate_series(1, 40000) g`, newID())
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(ctx, `VACUUM ANALYZE webhook_deliveries`)
	require.NoError(t, err)

	t.Run("no second index holds the pending rows in the order they are due", func(t *testing.T) {
		rows, err := testDB.Pool.Query(ctx, `
			SELECT i.indexrelid::regclass::text
			FROM pg_index i
			JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
			WHERE i.indrelid = 'webhook_deliveries'::regclass AND a.attname = 'next_retry_at'`)
		require.NoError(t, err)
		indexes, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		assert.Equal(t, []string{pendingIndex}, indexes)
	})

	for name, read := range map[string]func(q *store.Queries) error{
		"the age of the oldest due delivery": func(q *store.Queries) error {
			_, err := q.ReadDeliveryLag(ctx, system)
			return err
		},
		"the due deliveries": func(q *store.Queries) error {
			_, err := q.ListPendingWebhookRetries(ctx)
			return err
		},
		"the due deliveries of runs": func(q *store.Queries) error {
			_, err := q.ListPendingRunWebhookDeliveries(ctx)
			return err
		},
		"the stuck deliveries": func(q *store.Queries) error {
			_, err := q.ResetStuckWebhookDeliveries(ctx)
			return err
		},
	} {
		t.Run("the index serves "+name, func(t *testing.T) {
			db := inRolledBackTx(t, ctx)
			require.NoError(t, read(store.New(db)))
			require.Len(t, db.plans, 1)
			assert.Contains(t, db.plans[0], pendingIndex)
			assert.NotContains(t, db.plans[0], "Seq Scan on webhook_deliveries")
		})
	}

	t.Run("the count of pending deliveries reads no other rows", func(t *testing.T) {
		db := inRolledBackTx(t, ctx)
		pending, err := store.New(db).CountPendingWebhookDeliveries(ctx)
		require.NoError(t, err)
		assert.EqualValues(t, 2000, pending)
		require.Len(t, db.plans, 1)
		assert.NotContains(t, db.plans[0], "Seq Scan")
	})

	// The claim plans inside a function, so the test asks what it read. The counters of a connection hold
	// what it read before too, until they are sent to the shared ones.
	t.Run("the index serves the claim", func(t *testing.T) {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		reads := func() (pending, whole int64) {
			require.NoError(t, tx.QueryRow(ctx, `
				SELECT pg_stat_get_xact_tuples_returned($1::text::regclass), pg_stat_get_xact_numscans('webhook_deliveries'::regclass)`,
				pendingIndex).Scan(&pending, &whole))
			return pending, whole
		}
		pendingBefore, wholeBefore := reads()

		claimed, err := store.New(tx).ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 50, PerHost: 10})
		require.NoError(t, err)
		assert.Len(t, claimed, 50)

		pending, whole := reads()
		assert.EqualValues(t, 200, pending-pendingBefore, "a claim reads its window of the oldest due rows by the index")
		assert.Zero(t, whole-wholeBefore)
	})
}

// inRolledBackTx returns a connection that keeps the plan of what it runs and undoes it after the test.
func inRolledBackTx(t *testing.T, ctx context.Context) *explainingDB {
	t.Helper()
	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(ctx) })
	return &explainingDB{DBTX: tx, t: t}
}
