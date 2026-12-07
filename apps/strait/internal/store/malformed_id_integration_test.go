//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/store"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tracer recognizes the errors a real server and driver produce, for a
// scalar parameter, an array parameter and a statement inside a transaction.
func TestMalformedIDTracerAgainstPostgres(t *testing.T) {
	ctx := context.Background()
	config, err := pgxpool.ParseConfig(testDB.ConnStr)
	require.NoError(t, err)
	config.ConnConfig.Tracer = store.MalformedIDTracer{}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	tests := []struct {
		name string
		sql  string
		arg  any
		want bool
	}{
		{name: "scalar", sql: `SELECT count(*) FROM jobs WHERE id = $1`, arg: "nope", want: true},
		{name: "array", sql: `SELECT count(*) FROM jobs WHERE id = ANY($1::uuid[])`, arg: []string{"nope"}, want: true},
		{name: "empty", sql: `SELECT count(*) FROM jobs WHERE id = $1`, arg: ""},
		{name: "valid", sql: `SELECT count(*) FROM jobs WHERE id = $1`, arg: newID()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reqCtx, ids := store.ContextWithMalformedIDs(ctx)
			var n int
			_ = pool.QueryRow(reqCtx, tt.sql, tt.arg).Scan(&n)
			assert.Equal(t, tt.want, ids.Seen())

			txCtx, txIDs := store.ContextWithMalformedIDs(ctx)
			tx, err := pool.Begin(txCtx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			_ = tx.QueryRow(txCtx, tt.sql, tt.arg).Scan(&n)
			assert.Equal(t, tt.want, txIDs.Seen())
		})
	}
}
