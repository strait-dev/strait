//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The release image of PostgreSQL sorts text by language. A server that sorts it
// as bytes, or records no version of its collation, hides an index that another
// image built in another order.
func TestTestDatabaseSortsTextAsTheReleaseImage(t *testing.T) {
	ctx := context.Background()

	t.Run("DB-150 text sorts by language and the collation has a version", func(t *testing.T) {
		var order []string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT array_agg(word ORDER BY word) FROM (VALUES ('B'), ('a-b'), ('ab'), ('a')) AS words (word)`).Scan(&order))
		assert.Equal(t, []string{"a", "a-b", "ab", "B"}, order)

		var recorded, actual *string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT datcollversion, pg_database_collation_actual_version(oid)
			FROM pg_database WHERE datname = current_database()`).Scan(&recorded, &actual))
		require.NotNil(t, recorded)
		assert.Equal(t, actual, recorded)
	})
}
