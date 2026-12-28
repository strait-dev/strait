//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// schemaBigTables carry no foreign keys: the application keeps them consistent
// and retention deletes children first.
var schemaBigTables = []string{
	"enqueue_outbox", "enqueue_outbox_history", "event_outbox", "events", "record_entries",
	"run_attempts", "run_events", "runs", "timers",
	// A later phase rebuilds these two without the keys they have today.
	"webhook_deliveries", "pipeline_step_runs",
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
			"webhook_deliveries": "run_waits",
			"pipeline_step_runs": "runs",
		})
	})

	// An environment key guards configuration a person writes: deleting the
	// environment is refused while a job or pipeline is in it, and takes the
	// settings written for it. Rows that record or queue work hold the value of
	// their parent and no key, so a delete neither removes history nor waits for
	// it, and an insert takes no lock on the environment row.
	t.Run("DB-052 only configuration tables have a foreign key to environments", func(t *testing.T) {
		rows, err := testDB.Pool.Query(ctx, `
			SELECT c.relname, k.confdeltype::text, pg_get_constraintdef(k.oid)
			FROM pg_constraint k
			JOIN pg_class c ON c.oid = k.conrelid
			WHERE k.contype = 'f' AND k.confrelid = 'environments'::regclass AND NOT c.relispartition`)
		require.NoError(t, err)
		defer rows.Close()
		onDelete := map[string]string{}
		for rows.Next() {
			var table, action, definition string
			require.NoError(t, rows.Scan(&table, &action, &definition))
			onDelete[table] = action
			if table != "jobs" {
				assert.Contains(t, definition, "(project_id,", "%s: the key holds the project too", table)
			}
		}
		require.NoError(t, rows.Err())
		const refused, cascade = "a", "c"
		testutil.AssertEqual(t, onDelete, map[string]string{
			"connections": cascade, "deployment_versions": cascade, "environments": refused, "jobs": refused,
			"log_drains": cascade, "notification_channels": cascade, "secrets": cascade, "support_grants": cascade,
			"webhook_subscriptions": cascade, "pipelines": refused, "workflow_endpoints": refused, "workflows": refused,
			"worker_signing_secrets": cascade,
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
