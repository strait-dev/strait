//go:build integration

package store_test

import (
	"context"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every table with project_id is classed here, and the tenancy page gives the
// reason for each. A new table joins one class.

// schemaEnvironmentColumn is the tables whose rows name their environment. The
// value says whether the column is NOT NULL: a NULL means the whole project.
var schemaEnvironmentColumn = map[string]bool{
	"api_keys": false, "connections": true, "event_outbox": false, "event_triggers": false,
	"job_versions": false, "jobs": false, "record_entries": false, "run_slots": false, "runs": false,
	"secrets": false, "trigger_keys": false,
}

// schemaEnvironmentOfParent is the environment-level tables whose rows are in the
// environment of the job, run or pipeline they hang off, which may have none.
var schemaEnvironmentOfParent = []string{
	"batch_buffer", "batch_operations", "billing_cost_events", "canary_deployments", "cost_holds",
	"cost_reservations", "debounce_pending", "enqueue_outbox", "enqueue_outbox_history", "event_export_dead",
	"job_memory", "job_slos", "job_stats_hourly", "run_attempts", "run_chains", "run_cost_owed", "run_parked",
	"run_stats", "schedules", "timers", "webhook_deliveries", "worker_tasks",
}

// schemaEnvironmentLater is the environment-level tables whose column comes with
// the phase that reshapes them.
var schemaEnvironmentLater = []string{
	"deployment_versions", "log_drain_cursors", "log_drain_feed", "log_drains", "notification_channels",
	"notification_deliveries", "webhook_subscriptions", "workers", "workflow_dead_letters", "workflow_runs",
	"workflow_simulations", "workflow_snapshots", "workflow_versions", "workflows",
}

// schemaProjectLevel is the tables whose rows belong to the whole project.
var schemaProjectLevel = []string{
	"audit_events_deadletter", "audit_signing_keys", "cli_device_codes", "cost_budgets", "cost_stats_hourly",
	"environments", "event_sources", "events", "idempotency_keys", "job_groups", "oidc_claim_mappings",
	"project_member_roles", "project_rate_limits", "project_roles", "project_settings", "project_tombstones",
	"record_checkpoints", "record_heads", "record_legal_holds", "resource_policies", "tag_policies",
	"usage_daily", "usage_leases", "workflow_policies",
}

// schemaProjectOptional is the tables where a row may name no project.
var schemaProjectOptional = []string{
	// An organization budget spans projects.
	"cost_budgets",
	// A device code exists before the approver picks a project.
	"cli_device_codes",
	// Reshaped with pipelines in phase 5.
	"workflow_snapshots",
}

// schemaTenancyClasses is each table's class as the tenancy page words it.
func schemaTenancyClasses() map[string]string {
	classes := map[string]string{}
	for table := range schemaEnvironmentColumn {
		classes[table] = "environment | column"
	}
	for _, table := range schemaEnvironmentOfParent {
		classes[table] = "environment | parent's"
	}
	for _, table := range schemaEnvironmentLater {
		classes[table] = "environment | later"
	}
	for _, table := range schemaProjectLevel {
		classes[table] = "project | none"
	}
	return classes
}

func TestSchemaTenancy(t *testing.T) {
	ctx := context.Background()
	classes := schemaTenancyClasses()
	require.Len(t, classes, len(schemaEnvironmentColumn)+len(schemaEnvironmentOfParent)+
		len(schemaEnvironmentLater)+len(schemaProjectLevel), "a table is in two classes")

	t.Run("DB-050 every table with project_id is classed and only environment tables name one", func(t *testing.T) {
		rows, err := testDB.Pool.Query(ctx, `
			SELECT c.relname, p.attnotnull, e.attname IS NOT NULL, COALESCE(e.attnotnull, false)
			FROM pg_class c
			JOIN pg_attribute p ON p.attrelid = c.oid AND p.attname = 'project_id' AND NOT p.attisdropped
			LEFT JOIN pg_attribute e ON e.attrelid = c.oid AND e.attname = 'environment_id' AND NOT e.attisdropped
			WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p') AND NOT c.relispartition`)
		require.NoError(t, err)
		defer rows.Close()
		var tables []string
		for rows.Next() {
			var table string
			var projectNotNull, hasEnvironment, environmentNotNull bool
			require.NoError(t, rows.Scan(&table, &projectNotNull, &hasEnvironment, &environmentNotNull))
			tables = append(tables, table)
			notNull, wantEnvironment := schemaEnvironmentColumn[table]
			assert.Equal(t, wantEnvironment, hasEnvironment, "%s: environment_id column", table)
			assert.Equal(t, notNull, environmentNotNull, "%s: environment_id NOT NULL", table)
			assert.Equal(t, !slices.Contains(schemaProjectOptional, table), projectNotNull,
				"%s: project_id NOT NULL", table)
		}
		require.NoError(t, rows.Err())
		assert.ElementsMatch(t, tables, slices.Collect(maps.Keys(classes)))
	})

	t.Run("DB-050 the tenancy page lists every table in its class", func(t *testing.T) {
		page, err := os.ReadFile("../../docs/architecture/data-and-tenancy.md")
		require.NoError(t, err)
		row := regexp.MustCompile("^\\| `([a-z_]+)` \\| (project|environment) \\| (column|parent's|later|none) \\| .+ \\|$")
		listed := map[string]string{}
		for line := range strings.SplitSeq(string(page), "\n") {
			if m := row.FindStringSubmatch(line); m != nil {
				listed[m[1]] = m[2] + " | " + m[3]
			}
		}
		assert.Equal(t, classes, listed)
	})
}
