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

// schemaEnvironment is the environment-level tables, each with where a row's
// environment comes from. Every one has environment_id, NULL for a row of the
// whole project, which only connections refuses.
var schemaEnvironment = map[string]string{
	"connections": "required",

	"api_keys": "caller's", "approval_routes": "caller's", "deployment_versions": "caller's", "events": "caller's", "jobs": "caller's", "log_drains": "caller's",
	"notification_channels": "caller's", "secrets": "caller's", "support_grants": "caller's", "webhook_subscriptions": "caller's",
	"workers": "caller's", "pipelines": "caller's",
	"worker_signing_secrets": "caller's",
	"workflow_endpoints":     "caller's", "workflows": "caller's",

	"batch_buffer": "job's", "batch_operations": "job's", "canary_deployments": "job's", "debounce_pending": "job's",
	"endpoint_health_scores": "job's", "enqueue_outbox": "job's", "enqueue_outbox_history": "job's", "job_memory": "job's", "job_slos": "job's",
	"job_versions": "job's", "run_stats": "job's", "runs": "job's",
	"schedules": "job's", "trigger_keys": "job's",

	"approvals": "run's", "billing_cost_events": "run's", "cost_holds": "run's", "cost_reservations": "run's", "run_waits": "run's",
	"log_drain_feed": "run's", "run_attempts": "run's", "run_cost_owed": "run's",
	"run_parked": "run's", "run_slots": "run's", "timers": "run's", "webhook_deliveries": "run's",
	"worker_tasks": "run's", "workflow_cleanups": "run's", "workflow_run_waits": "run's",

	"approval_decisions": "parent's", "event_export_dead": "parent's", "event_outbox": "parent's", "log_drain_cursors": "parent's",
	"notification_deliveries": "parent's", "record_entries": "parent's", "pipeline_dead_letters": "parent's",
	"pipeline_simulations": "parent's",
	"pipeline_versions":    "parent's",
	"workflow_versions":    "parent's",
}

// schemaProjectLevel is the tables whose rows belong to the whole project.
var schemaProjectLevel = []string{
	"approval_settings", "audit_events_deadletter", "audit_signing_keys", "big_value_refs", "big_values", "cli_device_codes", "cost_budgets",
	"environments", "event_sources", "idempotency_keys", "job_groups", "oidc_claim_mappings",
	"project_member_roles", "project_rate_limits", "project_roles", "project_settings", "project_tombstones",
	"record_checkpoints", "record_heads", "record_legal_holds", "resource_policies", "tag_policies",
	"usage_daily", "usage_leases", "pipeline_policies", "pipeline_undo_waits",
	"workflow_run_steps", "workflow_run_pauses", "project_event_counts",
	"webhook_url_approvals", "webhook_url_reviews", "event_sink_owed", "project_webhook_secrets",
}

// schemaProjectOptional is the tables where a row may name no project.
var schemaProjectOptional = []string{
	// An organization budget spans projects.
	"cost_budgets",
	// A device code exists before the approver picks a project.
	"cli_device_codes",
	// Reshaped with pipelines in phase 5.
}

// schemaTenancyClasses is each table's class as the tenancy page words it.
func schemaTenancyClasses() map[string]string {
	classes := map[string]string{}
	for table, source := range schemaEnvironment {
		classes[table] = "environment | " + source
	}
	for _, table := range schemaProjectLevel {
		classes[table] = "project | none"
	}
	return classes
}

func TestSchemaTenancy(t *testing.T) {
	ctx := context.Background()
	classes := schemaTenancyClasses()
	require.Len(t, classes, len(schemaEnvironment)+len(schemaProjectLevel), "a table is in two classes")

	t.Run("DB-050 every table with project_id is classed and every environment table names one", func(t *testing.T) {
		rows, err := testDB.Pool.Query(ctx, `
			SELECT c.relname, p.attnotnull, e.attname IS NOT NULL, COALESCE(e.attnotnull, false),
			       COALESCE(e.atttypid = 'uuid'::regtype, false)
			FROM pg_class c
			JOIN pg_attribute p ON p.attrelid = c.oid AND p.attname = 'project_id' AND NOT p.attisdropped
			LEFT JOIN pg_attribute e ON e.attrelid = c.oid AND e.attname = 'environment_id' AND NOT e.attisdropped
			WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p') AND NOT c.relispartition`)
		require.NoError(t, err)
		defer rows.Close()
		var tables []string
		for rows.Next() {
			var table string
			var projectNotNull, hasEnvironment, environmentNotNull, environmentUUID bool
			require.NoError(t, rows.Scan(&table, &projectNotNull, &hasEnvironment, &environmentNotNull, &environmentUUID))
			tables = append(tables, table)
			source, environmentLevel := schemaEnvironment[table]
			assert.Equal(t, environmentLevel, hasEnvironment, "%s: environment_id column", table)
			assert.Equal(t, environmentLevel, environmentUUID, "%s: environment_id is a uuid", table)
			assert.Equal(t, source == "required", environmentNotNull, "%s: environment_id NOT NULL", table)
			assert.Equal(t, !slices.Contains(schemaProjectOptional, table), projectNotNull,
				"%s: project_id NOT NULL", table)
		}
		require.NoError(t, rows.Err())
		assert.ElementsMatch(t, tables, slices.Collect(maps.Keys(classes)))
	})

	t.Run("DB-050 the tenancy page lists every table in its class", func(t *testing.T) {
		page, err := os.ReadFile("../../docs/architecture/data-and-tenancy.md")
		require.NoError(t, err)
		row := regexp.MustCompile("^\\| `([a-z_]+)` \\| (project|environment) \\| (required|caller's|job's|run's|parent's|none) \\| .+ \\|$")
		listed := map[string]string{}
		for line := range strings.SplitSeq(string(page), "\n") {
			if m := row.FindStringSubmatch(line); m != nil {
				listed[m[1]] = m[2] + " | " + m[3]
			}
		}
		assert.Equal(t, classes, listed)
	})
}
