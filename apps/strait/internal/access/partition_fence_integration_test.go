//go:build integration

package access_test

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ACC-241: a partition is held to the rule of its table. The application role either has no right on it, or meets a
// forced row level security policy there.
func TestACC241_PartitionsCarryTheFenceOfTheirTable(t *testing.T) {
	f := newAccessFixture(t)
	require.Positive(t, f.count(t, `
		SELECT count(*) FROM pg_inherits i JOIN pg_class p ON p.oid = i.inhparent
		WHERE p.relkind = 'p' AND p.relnamespace = 'public'::regnamespace AND p.relforcerowsecurity`),
		"no partition to look at")

	rows, err := f.db.Pool.Query(t.Context(), `
		SELECT c.relname::text
		FROM pg_inherits i
		JOIN pg_class p ON p.oid = i.inhparent
		JOIN pg_class c ON c.oid = i.inhrelid
		WHERE p.relkind = 'p' AND p.relnamespace = 'public'::regnamespace AND p.relforcerowsecurity
		  AND has_table_privilege('strait_app', c.oid, 'SELECT, INSERT, UPDATE, DELETE')
		  AND NOT (c.relrowsecurity AND c.relforcerowsecurity
		           AND EXISTS (SELECT 1 FROM pg_policy WHERE polrelid = c.oid))
		ORDER BY c.relname`)
	require.NoError(t, err)
	open, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	assert.Empty(t, open, "partitions the application role reaches without a policy")
}
