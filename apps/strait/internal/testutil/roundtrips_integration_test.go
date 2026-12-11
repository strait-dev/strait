//go:build integration

package testutil_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

func TestRoundTrips(t *testing.T) {
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "roundtrips")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })

	// transaction runs a statement before the lock, the lock, a savepoint around
	// a batch, and the commit.
	transaction := func(ctx context.Context, counter *testutil.RoundTrips) {
		pool, err := db.TracedPool(ctx, counter)
		require.NoError(t, err)
		defer pool.Close()
		require.NoError(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SELECT 1`); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `SELECT 'the lock'`); err != nil {
				return err
			}
			return pgx.BeginFunc(ctx, tx, func(savepoint pgx.Tx) error {
				batch := &pgx.Batch{}
				batch.Queue(`SELECT 2`)
				batch.Queue(`SELECT 3`)
				return savepoint.SendBatch(ctx, batch).Close()
			})
		}))
	}

	t.Run("counts each statement and a batch once", func(t *testing.T) {
		counter := &testutil.RoundTrips{}
		transaction(ctx, counter)
		// begin, two statements, savepoint, batch, release, commit.
		assert.EqualValues(t, 7, counter.Count())
		counter.Reset()
		assert.Zero(t, counter.Count())
	})

	t.Run("measures from the lock to the commit", func(t *testing.T) {
		counter := &testutil.RoundTrips{LockStatement: "the lock"}
		transaction(ctx, counter)
		trips, held := counter.Locked()
		// savepoint, batch, release and commit.
		assert.EqualValues(t, 4, trips)
		assert.Positive(t, held)
	})

	t.Run("a scoped counter ignores other contexts", func(t *testing.T) {
		counter := &testutil.RoundTrips{ScopedOnly: true}
		transaction(ctx, counter)
		assert.Zero(t, counter.Count())
		transaction(counter.Scope(ctx), counter)
		assert.EqualValues(t, 7, counter.Count())
	})
}
