//go:build integration

package testutil

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A table CleanTables does not empty carries one test's rows into the next, and a test that
// counts rows then passes alone and fails when it is repeated. Every table must be listed, or
// reached by CASCADE through a foreign key from a listed one, unless migrations seed it.
func TestCleanTablesCoversEveryTable(t *testing.T) {
	ctx := context.Background()
	db, err := SetupSharedTestDB(ctx, "../../migrations", "clean-cover")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })

	t.Run("TOOL-019 every table is emptied or seeded by a migration", func(t *testing.T) {
		seeded := []string{"event_outbox_relay", "schema_migrations", "schema_version"}
		rows, err := db.Pool.Query(ctx, `
			WITH RECURSIVE reached(name) AS (
				SELECT unnest($1::text[])
				UNION
				SELECT child.relname::text COLLATE "default"
				FROM pg_constraint fk
				JOIN pg_class child ON child.oid = fk.conrelid
				JOIN pg_class parent ON parent.oid = fk.confrelid
				JOIN reached ON reached.name = parent.relname::text
				WHERE fk.contype = 'f' AND child.relnamespace = 'public'::regnamespace
			)
			SELECT c.relname::text
			FROM pg_class c
			WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p') AND NOT c.relispartition
			  AND c.relname::text <> ALL ($2::text[])
			  AND c.relname::text NOT IN (SELECT name FROM reached)
			ORDER BY 1`, cleanedTables, seeded)
		require.NoError(t, err)
		defer rows.Close()
		var missing []string
		for rows.Next() {
			var name string
			require.NoError(t, rows.Scan(&name))
			missing = append(missing, name)
		}
		require.NoError(t, rows.Err())
		assert.Empty(t, missing, "add these tables to cleanedTables, or to the seeded list when a migration fills them")
	})

	t.Run("TOOL-019 cleaning leaves the rows migrations seed", func(t *testing.T) {
		require.NoError(t, db.CleanTables(ctx))
		for _, table := range []string{"event_outbox_relay", "schema_migrations", "schema_version"} {
			var n int
			require.NoError(t, db.Pool.QueryRow(ctx, "SELECT count(*) FROM public."+table).Scan(&n))
			assert.Positive(t, n, table)
		}
	})
}
