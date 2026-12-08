package store

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTransactionRequestOnADatabaseWithoutTransactions(t *testing.T) {
	t.Parallel()

	// mockDBTX does not implement a transaction beginner, like the fakes in unit tests.
	newQueries := func(t *testing.T) (*Queries, *int) {
		t.Helper()
		statements := 0
		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				statements++
				return &mockRow{scanFn: func(...any) error { return nil }}
			},
		}
		return New(db), &statements
	}

	t.Run("DB-045 WithTxQueries fails with the typed error and never runs the callback", func(t *testing.T) {
		t.Parallel()
		q, statements := newQueries(t)
		called := false

		err := q.WithTxQueries(context.Background(), func(*Queries) error {
			called = true
			return nil
		})

		require.ErrorIs(t, err, ErrTransactionUnsupported)
		assert.False(t, called, "the callback must not run without a transaction")
		assert.Zero(t, *statements, "no statement ran outside a transaction")
	})

	t.Run("DB-045 WithTx fails with the typed error and never runs the callback", func(t *testing.T) {
		t.Parallel()
		q, statements := newQueries(t)
		called := false

		err := q.WithTx(context.Background(), func(context.Context, DBTX) error {
			called = true
			return nil
		})

		require.ErrorIs(t, err, ErrTransactionUnsupported)
		assert.False(t, called)
		assert.Zero(t, *statements)
	})

	t.Run("DB-045 WithTxOptions fails with the typed error and never runs the callback", func(t *testing.T) {
		t.Parallel()
		q, statements := newQueries(t)
		called := false

		err := q.withTxOptions(context.Background(), pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(*Queries) error {
			called = true
			return nil
		})

		require.ErrorIs(t, err, ErrTransactionUnsupported)
		assert.False(t, called)
		assert.Zero(t, *statements)
	})

	t.Run("DB-045 store methods that need a transaction wrap the same typed error", func(t *testing.T) {
		t.Parallel()
		q, statements := newQueries(t)

		require.ErrorIs(t, q.ResetRunIdempotencyKey(context.Background(), scopedProject(unitScopeProjectID), "run-1"), ErrTransactionUnsupported)
		require.ErrorIs(t,
			q.ReceiveEventAndRequeueRun(context.Background(), scopedProject(unitScopeProjectID), "trigger-1", nil, time.Now(), "run-1"),
			ErrTransactionUnsupported)
		assert.Zero(t, *statements)
	})

	t.Run("DB-045 the typed error is a different failure from a pool or server outage", func(t *testing.T) {
		t.Parallel()

		for _, other := range []error{ErrDBUnavailable, ErrPoolTimeout, ErrStatementTimeout, ErrLockTimeout, ErrIdleInTransactionTimeout} {
			require.NotErrorIs(t, ErrTransactionUnsupported, other)
			require.NotErrorIs(t, ClassifyDBError(ErrTransactionUnsupported), other)
		}
	})
}
