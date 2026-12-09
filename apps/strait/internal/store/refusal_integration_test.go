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
func TestRefusalTracerAgainstPostgres(t *testing.T) {
	ctx := context.Background()
	config, err := pgxpool.ParseConfig(testDB.ConnStr)
	require.NoError(t, err)
	config.ConnConfig.Tracer = store.RefusalTracer{}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	tests := []struct {
		name string
		sql  string
		arg  any
		want store.Refusal
	}{
		{name: "REST-219 scalar uuid", sql: `SELECT count(*) FROM jobs WHERE id = $1`, arg: "nope", want: store.RefusalMalformedID},
		{name: "REST-219 array uuid", sql: `SELECT count(*) FROM jobs WHERE id = ANY($1::uuid[])`, arg: []string{"nope"}, want: store.RefusalMalformedID},
		// The server rejects the NUL byte (22021) before it parses the uuid, so the refusal is the text
		// one; the API answers both with a 400.
		{name: "REST-219 NUL in a uuid", sql: `SELECT count(*) FROM jobs WHERE id = $1`, arg: "a\x00b", want: store.RefusalMalformedText},
		{name: "REST-219 NUL in text", sql: `SELECT count(*) FROM jobs WHERE slug = $1`, arg: "a\x00b", want: store.RefusalMalformedText},
		{name: "REST-219 empty uuid", sql: `SELECT count(*) FROM jobs WHERE id = $1`, arg: ""},
		{name: "REST-219 valid uuid", sql: `SELECT count(*) FROM jobs WHERE id = $1`, arg: newID()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reqCtx, refusals := store.ContextWithRefusals(ctx)
			var n int
			_ = pool.QueryRow(reqCtx, tt.sql, tt.arg).Scan(&n)
			assert.Equal(t, tt.want, refusals.Reason())

			txCtx, txRefusals := store.ContextWithRefusals(ctx)
			tx, err := pool.Begin(txCtx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			_ = tx.QueryRow(txCtx, tt.sql, tt.arg).Scan(&n)
			assert.Equal(t, tt.want, txRefusals.Reason())
		})
	}
}
