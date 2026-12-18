//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// Tables keyed by what they describe. They have no id of their own.
var schemaNaturalKeys = map[string]string{
	"anomaly_settings":           "org_id",
	"approval_settings":          "project_id",
	"big_value_refs":             "project_id,owner_kind,owner_id,value_id",
	"audit_signing_keys":         "project_id,rotation_epoch",
	"billing_cost_events":        "idempotency_key",
	"cache_namespace_versions":   "namespace,cache_key",
	"cost_budget_breaches":       "budget_id,period_key",
	"cost_budget_counter_shards": "budget_id,shard",
	"cost_budget_counters":       "budget_id",
	"cost_holds":                 "run_id",
	"cost_reservations":          "run_id",
	"cost_stats_hourly":          "project_id,hour",
	// One row while deliveries are paused, none otherwise.
	"delivery_pause":         "only_row",
	"endpoint_circuit_state": "endpoint_url",
	"endpoint_health_scores": "endpoint_url",
	"idempotency_keys":       "project_id,key",
	"job_cost_estimates":     "job_id",
	"run_stats":              "project_id,job_id,span_secs,bucket,outcome,latency_bin",
	"job_stats_hourly":       "job_id,hour",
	"log_drain_cursors":      "project_id,drain_id",
	// seq is the order drain cursors resume from.
	"log_drain_feed":            "project_id,seq",
	"outbox_claims":             "outbox_id",
	"org_former_members":        "org_id,user_id",
	"org_members":               "org_id,user_id",
	"revoked_sessions":          "session_id",
	"project_settings":          "project_id",
	"project_tombstones":        "project_id",
	"record_heads":              "project_id",
	"project_rate_limits":       "project_id",
	"query_plan_baselines":      "query_name",
	"run_child_waits":           "run_id",
	"run_cost_owed":             "run_id",
	"run_parked":                "run_id",
	"run_slots":                 "run_id",
	"run_state":                 "run_id,state_key",
	"run_timeline_counts":       "run_id",
	"schedules":                 "target_kind,target_id",
	"strait_pgque_ready_events": "run_id,ready_generation",
	"strait_pgque_routes":       "route_key",
	"timers":                    "kind,subject_id",
	"usage_daily":               "project_id,day,meter,shard",
	"usage_lease_shards":        "lease_id,shard",
	"event_sink_owed":           "event_id,sink",
	"webhook_url_approvals":     "project_id,url_hash",
	"webhook_url_reviews":       "project_id",
	"workflow_run_steps":        "run_id,step_key",
	"workflow_run_pauses":       "run_id",
	// One cleanup run for each parent.
	"workflow_cleanups": "parent_run_id",
	// One row for each project and slot, which spreads the sends of a project.
	"project_event_counts": "project_id,slot",
	"pipeline_run_labels":  "pipeline_run_id,label_key",
	"pipeline_undo_waits":  "run_id",
}

// Tables whose id is not a uuid, with the type it has instead.
var schemaOtherIDs = map[string]string{
	// Append-only ledgers whose readers resume from the highest id seen.
	"outbox_batches": "bigint",
	// Single-row tables.
	"event_export_batch": "boolean",
	"event_outbox_relay": "boolean",
	"schema_version":     "integer",
	// Ids issued outside Strait or built from other values.
	"run_waits":         "text",
	"known_actors":      "text",
	"workers":           "text",
	"pipeline_versions": "text",
}

// Columns named like a reference that hold text on purpose.
var schemaTextReferences = map[string]bool{
	// An event trigger's id is text, so the column that names any aggregate is too.
	"event_outbox.aggregate_id":           true,
	"event_sink_owed.aggregate_id":        true,
	"anomaly_settings.org_id":             true,
	"api_keys.org_id":                     true,
	"billing_cost_events.org_id":          true,
	"connections.external_account_id":     true,
	"org_former_members.user_id":          true,
	"org_members.user_id":                 true,
	"revoked_sessions.session_id":         true,
	"record_entries.actor_id":             true,
	"record_entries.request_id":           true,
	"record_entries.subject_id":           true,
	"record_entries.trace_id":             true,
	"audit_events_deadletter.actor_id":    true,
	"audit_events_deadletter.request_id":  true,
	"audit_events_deadletter.resource_id": true,
	"audit_events_deadletter.shard_id":    true,
	"audit_events_deadletter.trace_id":    true,
	"run_attempts.worker_id":              true,
	// The subject is an event trigger or an approval, whose ids are text, or a uuid.
	"timers.subject_id":                   true,
	"pipeline_dead_letters.subject_id":    true,
	"pipeline_versions.version_id":        true,
	"pipelines.version_id":                true,
	"runs.pipeline_version_id":            true,
	"webhook_deliveries.event_trigger_id": true,
	"project_member_roles.user_id":        true,
	"resource_policies.resource_id":       true,
	"resource_policies.user_id":           true,
	"tag_policies.user_id":                true,
	"pipeline_simulations.user_id":        true,
	"worker_tasks.worker_id":              true,
	// Names of processes, not rows.
	"worker_tasks.engine_id":  true,
	"worker_tasks.gateway_id": true,
	"workers.gateway_id":      true,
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
			  -- The runner's version table, and the one testutil's migrator keeps.
			  AND c.relname NOT IN ('strait_migrations', 'schema_migrations')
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
