//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// A request that only reads has no transaction to poison, so the scope itself
// remembers that a statement failed. A handler that dropped the error must not
// be able to answer as if it had read everything.
func TestReadScopeRemembersAFailedStatement_DB100(t *testing.T) {
	for name, mode := range map[string]pgx.QueryExecMode{
		"prepared statements":    pgx.QueryExecModeCacheStatement,
		"no prepared statements": pgx.QueryExecModeCacheDescribe,
	} {
		t.Run(name, func(t *testing.T) { testReadScopeFailures(t, mode) })
	}
}

func testReadScopeFailures(t *testing.T, mode pgx.QueryExecMode) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, testDB.CleanTables(ctx))

	pool := rlsPool(t, ctx, nil, mode)
	db := store.RoutedDBForTest(store.NewWithContextRouting(pool))
	projectID := testutil.ID("read-scope-failures")

	// fails runs half way through: the first row is read before the error.
	const failsOnSecondRow = `SELECT 1 / (2 - n) FROM generate_series(1, 3) AS n`

	failures := map[string]func(context.Context){
		"an exec": func(ctx context.Context) {
			_, _ = db.Exec(ctx, `SELECT no_such_function()`)
		},
		"a query refused when sent": func(ctx context.Context) {
			if rows, err := db.Query(ctx, `SELECT * FROM no_such_table`); err == nil {
				rows.Close()
			}
		},
		"a query that fails while its rows are read": func(ctx context.Context) {
			rows, err := db.Query(ctx, failsOnSecondRow)
			if err != nil {
				return
			}
			for rows.Next() {
				var n int
				_ = rows.Scan(&n)
			}
		},
		"a row read": func(ctx context.Context) {
			var n int
			_ = db.QueryRow(ctx, `SELECT 1 / 0`).Scan(&n)
		},
		"a row of the wrong type": func(ctx context.Context) {
			var n int
			_ = db.QueryRow(ctx, `SELECT 'word'`).Scan(&n)
		},
		"a statement whose caller gave up": func(ctx context.Context) {
			gone, cancel := context.WithCancel(ctx)
			cancel()
			_, _ = db.Exec(gone, `SELECT 1`)
		},
		"a commit of a transaction opened under the scope": func(ctx context.Context) {
			tx, err := db.(store.TxBeginner).Begin(ctx)
			if err != nil {
				return
			}
			_, _ = tx.Exec(ctx, `SELECT 1 / 0`)
			_ = tx.Commit(ctx)
		},
	}
	for name, run := range failures {
		t.Run("DB-100 "+name+" is remembered", func(t *testing.T) {
			scoped, reads := store.ContextWithReadScope(ctx, projectID, time.Second)

			run(scoped)

			assert.Error(t, reads.Failure())
		})
	}

	successes := map[string]func(*testing.T, context.Context){
		"a row that is not there": func(t *testing.T, ctx context.Context) {
			t.Helper()
			var n int
			require.ErrorIs(t, db.QueryRow(ctx, `SELECT 1 WHERE false`).Scan(&n), pgx.ErrNoRows)
		},
		"rows closed before the last one": func(t *testing.T, ctx context.Context) {
			t.Helper()
			rows, err := db.Query(ctx, `SELECT n FROM generate_series(1, 3) AS n`)
			require.NoError(t, err)
			require.True(t, rows.Next())
			rows.Close()
			require.NoError(t, rows.Err())
		},
		"a failure the caller rolled back": func(t *testing.T, ctx context.Context) {
			t.Helper()
			tx, err := db.(store.TxBeginner).Begin(ctx)
			require.NoError(t, err)
			_, err = tx.Exec(ctx, `SELECT 1 / 0`)
			require.Error(t, err)
			require.NoError(t, tx.Rollback(ctx))
		},
	}
	for name, run := range successes {
		t.Run("DB-100 "+name+" is not a failure", func(t *testing.T) {
			scoped, reads := store.ContextWithReadScope(ctx, projectID, time.Second)

			run(t, scoped)

			assert.NoError(t, reads.Failure())
		})
	}

	t.Run("DB-100 a failure in a widened scope is the request's", func(t *testing.T) {
		scoped, reads := store.ContextWithReadScope(ctx, projectID, time.Second)
		wide, ok := store.ContextAcrossProjects(scoped)
		require.True(t, ok)

		_, _ = db.Exec(wide, `SELECT 1 / 0`)

		assert.Error(t, reads.Failure())
	})
}
