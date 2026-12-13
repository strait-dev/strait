//go:build integration

package store_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// RefusalOf recognizes the errors a real server and driver produce, for a
// scalar parameter, an array parameter and a statement inside a transaction.
func TestRefusalOfAgainstPostgres(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name string
		sql  string
		arg  any
		want int
	}{
		{name: "REST-219 scalar uuid", sql: `SELECT count(*) FROM jobs WHERE id = $1`, arg: "nope", want: http.StatusBadRequest},
		{name: "REST-219 array uuid", sql: `SELECT count(*) FROM jobs WHERE id = ANY($1::uuid[])`, arg: []string{"nope"}, want: http.StatusBadRequest},
		{name: "REST-219 NUL in a uuid", sql: `SELECT count(*) FROM jobs WHERE id = $1`, arg: "a\x00b", want: http.StatusBadRequest},
		{name: "REST-219 NUL in text", sql: `SELECT count(*) FROM jobs WHERE slug = $1`, arg: "a\x00b", want: http.StatusBadRequest},
		{name: "REST-219 empty uuid", sql: `SELECT count(*) FROM jobs WHERE id = $1`, arg: ""},
		{name: "REST-219 valid uuid", sql: `SELECT count(*) FROM jobs WHERE id = $1`, arg: newID()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var n int
			status, _, _ := store.RefusalOf(testDB.Pool.QueryRow(ctx, tt.sql, tt.arg).Scan(&n))
			assert.Equal(t, tt.want, status)

			tx, err := testDB.Pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			status, _, _ = store.RefusalOf(tx.QueryRow(ctx, tt.sql, tt.arg).Scan(&n))
			assert.Equal(t, tt.want, status)
		})
	}
}
