//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/testutil"

	"github.com/stretchr/testify/require"
)

// schemaBigTables carry no foreign keys: the application keeps them consistent
// and retention deletes children first.
var schemaBigTables = []string{
	"enqueue_outbox", "enqueue_outbox_history", "event_outbox", "events", "record_entries",
	"run_attempts", "run_events", "runs", "timers",
	// A later phase rebuilds these two without the keys they have today.
	"webhook_deliveries", "workflow_step_runs",
}

func TestSchemaForeignKeys(t *testing.T) {
	ctx := context.Background()

	referenced := func(t *testing.T, tables []string) map[string]string {
		t.Helper()
		rows, err := testDB.Pool.Query(ctx, `
			SELECT c.relname, string_agg(DISTINCT f.relname, ',' ORDER BY f.relname)
			FROM pg_constraint k
			JOIN pg_class c ON c.oid = k.conrelid
			JOIN pg_class f ON f.oid = k.confrelid
			WHERE k.contype = 'f' AND k.connamespace = 'public'::regnamespace
			  AND NOT c.relispartition AND c.relname = ANY($1)
			GROUP BY c.relname`, tables)
		require.NoError(t, err)
		defer rows.Close()
		keys := map[string]string{}
		for rows.Next() {
			var table, targets string
			require.NoError(t, rows.Scan(&table, &targets))
			keys[table] = targets
		}
		require.NoError(t, rows.Err())
		return keys
	}

	t.Run("DB-052 big tables have no foreign keys", func(t *testing.T) {
		testutil.AssertEqual(t, referenced(t, schemaBigTables), map[string]string{
			"webhook_deliveries": "event_triggers,workflow_runs",
			"workflow_step_runs": "workflow_runs",
		})
	})

	t.Run("DB-052 config tables have foreign keys", func(t *testing.T) {
		config := []string{
			"connections", "environments", "job_versions", "jobs", "project_member_roles", "project_roles", "secrets",
		}
		testutil.AssertEqual(t, referenced(t, config), map[string]string{
			"connections":          "environments",
			"environments":         "environments",
			"job_versions":         "jobs",
			"jobs":                 "environments,job_groups",
			"project_member_roles": "project_roles",
			"project_roles":        "project_roles",
			"secrets":              "environments,jobs",
		})
	})
}
