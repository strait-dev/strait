//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Tables keyed by what they describe. They have no id of their own.
var schemaNaturalKeys = map[string]string{
	"anomaly_settings":                     "org_id",
	"audit_chain_checkpoints":              "project_id",
	"audit_signing_keys":                   "project_id,rotation_epoch",
	"billing_cost_events":                  "idempotency_key",
	"cache_namespace_versions":             "namespace,cache_key",
	"cost_stats_hourly":                    "project_id,hour",
	"dlq_counts":                           "project_id,job_id",
	"endpoint_circuit_state":               "endpoint_url",
	"endpoint_health_scores":               "endpoint_url",
	"idempotency_keys":                     "project_id,key",
	"job_active_counts":                    "job_id,concurrency_key",
	"job_cost_estimates":                   "job_id",
	"job_run_active_claims":                "run_id,ready_generation",
	"job_run_idempotency":                  "job_id,idempotency_key",
	"job_run_queue":                        "run_id",
	"job_run_state":                        "run_id",
	"job_run_terminal_state":               "run_id",
	"job_stats_hourly":                     "job_id,hour",
	"outbox_claims":                        "outbox_id",
	"org_members":                          "org_id,user_id",
	"project_settings":                     "project_id",
	"project_rate_limits":                  "project_id",
	"query_plan_baselines":                 "query_name",
	"queue_entries":                        "run_id",
	"run_state":                            "run_id,state_key",
	"strait_pgque_ready_events":            "run_id,ready_generation",
	"strait_pgque_routes":                  "route_key",
	"usage_daily":                          "project_id,day,meter",
	"workflow_progression_event_claims":    "event_id",
	"workflow_progression_event_processed": "event_id",
	"workflow_run_labels":                  "workflow_run_id,label_key",
}

// Tables whose id is not a uuid, with the type it has instead.
var schemaOtherIDs = map[string]string{
	// Append-only ledgers whose readers resume from the highest id seen.
	"job_retries":                 "bigint",
	"job_run_cache_versions":      "bigint",
	"job_run_heartbeats":          "bigint",
	"job_run_lifecycle_events":    "bigint",
	"job_run_priority_events":     "bigint",
	"job_run_ready_events":        "bigint",
	"job_run_visibility_events":   "bigint",
	"outbox_batches":              "bigint",
	"queue_batch_ticks":           "bigint",
	"queue_batches":               "bigint",
	"workflow_progression_events": "bigint",
	// Single-row tables.
	"event_outbox_relay":     "boolean",
	"queue_batch_seal_state": "boolean",
	"schema_version":         "integer",
	// Ids issued outside Strait or built from other values.
	"event_triggers":          "text",
	"known_actors":            "text",
	"workers":                 "text",
	"workflow_step_approvals": "text",
	"workflow_version_steps":  "text",
	"workflow_versions":       "text",
}

// Columns named like a reference that hold text on purpose.
var schemaTextReferences = map[string]bool{
	// An event trigger's id is text, so the column that names any aggregate is too.
	"event_outbox.aggregate_id":                  true,
	"anomaly_settings.org_id":                    true,
	"api_keys.org_id":                            true,
	"billing_cost_events.org_id":                 true,
	"connections.external_account_id":            true,
	"org_members.user_id":                        true,
	"audit_events.actor_id":                      true,
	"audit_events.request_id":                    true,
	"audit_events.resource_id":                   true,
	"audit_events.shard_id":                      true,
	"audit_events.trace_id":                      true,
	"audit_events_deadletter.actor_id":           true,
	"audit_events_deadletter.request_id":         true,
	"audit_events_deadletter.resource_id":        true,
	"audit_events_deadletter.shard_id":           true,
	"audit_events_deadletter.trace_id":           true,
	"job_runs.job_version_id":                    true,
	"job_runs_history.job_version_id":            true,
	"job_versions.version_id":                    true,
	"jobs.version_id":                            true,
	"workflow_snapshots.version_id":              true,
	"workflow_versions.version_id":               true,
	"workflows.version_id":                       true,
	"workflow_runs.workflow_version_id":          true,
	"workflow_version_steps.workflow_version_id": true,
	"webhook_deliveries.event_trigger_id":        true,
	"project_member_roles.user_id":               true,
	"resource_policies.resource_id":              true,
	"resource_policies.user_id":                  true,
	"tag_policies.user_id":                       true,
	"workflow_simulations.user_id":               true,
	"worker_tasks.worker_id":                     true,
}

func TestSchemaConformance(t *testing.T) {
	ctx := context.Background()

	t.Run("DB-049 every table is keyed by a uuidv7 id or is listed", func(t *testing.T) {
		rows, err := testDB.Pool.Query(ctx, `
			SELECT c.relname,
			       COALESCE(string_agg(a.attname, ',' ORDER BY array_position(i.indkey::int2[], a.attnum)), ''),
			       COALESCE(max(format_type(a.atttypid, a.atttypmod)) FILTER (WHERE a.attname = 'id'), ''),
			       COALESCE(max(pg_get_expr(d.adbin, d.adrelid)) FILTER (WHERE a.attname = 'id'), '')
			FROM pg_class c
			LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary
			LEFT JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey)
			LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
			WHERE c.relnamespace = 'public'::regnamespace
			  AND c.relkind IN ('r', 'p') AND NOT c.relispartition
			  AND c.relname <> 'strait_migrations'
			GROUP BY c.relname`)
		require.NoError(t, err)
		defer rows.Close()

		seenNatural := map[string]string{}
		seenOther := map[string]string{}
		keyedByUUID := 0
		for rows.Next() {
			var table, key, idType, idDefault string
			require.NoError(t, rows.Scan(&table, &key, &idType, &idDefault))
			switch {
			case idType == "uuid":
				assert.Equal(t, "uuidv7()", idDefault, "%s.id default", table)
				keyedByUUID++
			case idType != "":
				seenOther[table] = idType
			default:
				seenNatural[table] = key
			}
		}
		require.NoError(t, rows.Err())

		assert.Positive(t, keyedByUUID)
		testutil.AssertEqual(t, seenOther, schemaOtherIDs)
		testutil.AssertEqual(t, seenNatural, schemaNaturalKeys)
	})

	t.Run("DB-049 ids from one transaction increase", func(t *testing.T) {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()

		projectID := testutil.ID("schema-conformance")
		previous := ""
		for i := range 50 {
			var id string
			require.NoError(t, tx.QueryRow(ctx,
				`INSERT INTO environments (project_id, name, slug) VALUES ($1, $2, $2) RETURNING id`,
				projectID, testutil.ID("env")+string(rune('A'+i)),
			).Scan(&id))
			require.Greater(t, id, previous, "insert %d", i)
			previous = id
		}
	})

	t.Run("a reference is a uuid unless it is listed", func(t *testing.T) {
		rows, err := testDB.Pool.Query(ctx, `
			SELECT c.relname || '.' || a.attname
			FROM pg_class c
			JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
			WHERE c.relnamespace = 'public'::regnamespace
			  AND c.relkind IN ('r', 'p') AND NOT c.relispartition
			  AND a.attname LIKE '%\_id'
			  AND a.atttypid = 'text'::regtype`)
		require.NoError(t, err)
		defer rows.Close()

		seen := map[string]bool{}
		for rows.Next() {
			var column string
			require.NoError(t, rows.Scan(&column))
			seen[column] = true
		}
		require.NoError(t, rows.Err())
		testutil.AssertEqual(t, seen, schemaTextReferences)
	})
}
