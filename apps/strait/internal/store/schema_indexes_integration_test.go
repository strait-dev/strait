//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An index of a tenant table leads with project_id, so a read of one project
// walks only that project. The indexes that do not are listed under why. A
// primary key is not listed.
var schemaIndexesNotByProject = map[string][]string{
	"looked up by a secret before the caller has a project": {
		"cli_device_codes_device_code_key", "cli_device_codes_user_code_key", "idx_api_keys_key_hash",
		"idx_support_grants_key_hash",
	},
	"a queue, relay, timer or retention scan across projects": {
		"idx_api_keys_grace_expires_at", "idx_batch_buffer_created", "idx_big_values_sweep_after", "idx_cli_device_codes_expires_at",
		"idx_connections_revoked", "idx_debounce_pending_fire", "idx_enqueue_outbox_unconsumed",
		"idx_event_outbox_failed", "idx_event_outbox_pending", "idx_event_outbox_unexported",
		"idx_event_sink_owed_due", "idx_event_sink_owed_failed", "idx_event_sink_owed_oldest",
		"idx_idempotency_keys_expires", "idx_job_memory_ttl", "idx_jobs_on_batch_window_secs_batch_max_size",
		"idx_outbox_history_consumed_at", "idx_run_cost_owed_owed_at",
		"idx_run_parked_gated", "idx_runs_due", "idx_runs_expires", "idx_runs_held", "idx_runs_live",
		"idx_runs_pipeline_definition_open", "idx_runs_wake_due", "idx_schedules_next_fire_at", "idx_timers_fire_at", "idx_trigger_keys_expires",
	},
	// The run engine holds a run, job or batch id when it reads these, in some
	// paths before it has read the project.
	"the run engine reads by the id of a run or of its parent": {
		"idx_cost_holds_open", "idx_run_parked_released", "idx_run_parked_waiting",
		"idx_run_parked_waiting_key", "idx_run_slots_definition", "idx_runs_batch", "idx_runs_continued_from",
		"idx_runs_definition_created", "idx_runs_idempotency", "idx_runs_parent", "idx_runs_pipeline_step", "idx_runs_replay_of",
		"run_attempts_run_attempt_key",
	},
	// Postgres checks a foreign key by the referencing column alone, and the
	// unique keys here are unique per parent, which belongs to one project.
	"backs a foreign key, or is a key unique within its parent": {
		"debounce_pending_job_id_debounce_key_key", "idx_batch_buffer_job_key",
		"idx_canary_deployments_active_job", "idx_canary_deployments_active_pipeline",
		"idx_canary_deployments_job_latest", "idx_connections_environment_id", "idx_cost_budgets_job",
		"idx_enqueue_outbox_retry_of_active", "idx_environments_parent_id", "idx_jobs_group_id",
		"idx_oidc_claim_mappings_role_id", "idx_project_roles_parent_role_id", "idx_secrets_environment_id",
		"idx_secrets_job_id", "job_versions_job_id_version_key",
		"idx_deployment_versions_replaced", "idx_deployment_versions_rollback_from",
		"workflow_versions_code_version_key", "workflow_versions_workflow_id_id_key",
		"workflow_run_waits_step_key", "workflow_cleanups_cleanup_run_id_key",
	},
	"read by organization, which spans its projects": {
		"cost_budgets_owner_period_key", "idx_api_keys_org_active_created", "idx_api_keys_org_id",
	},
	"unique across projects": {
		"event_export_dead_event_key", "idx_jobs_version_id",
	},
	// A GIN index cannot lead with a uuid. The planner combines it with the
	// project index of the same table.
	"a GIN index over a document column": {
		"idx_jobs_default_run_metadata_gin", "idx_jobs_tags",
	},
	"the waits of one run or step, or of every project for the timer leader and the sweeps": {
		"idx_run_waits_job_run", "idx_run_waits_job_run_waiting", "idx_run_waits_pipeline_run", "idx_run_waits_reconcile",
		"idx_run_waits_run_event", "idx_run_waits_status_expires", "idx_run_waits_step_run",
	},
	"workers, reshaped in phase 4": {
		"idx_worker_tasks_gateway", "idx_worker_tasks_open_run_owner", "idx_worker_tasks_run", "idx_worker_tasks_worker",
		"idx_workers_last_seen", "idx_workers_stream_lease_expires_at",
	},
	"pipelines, reshaped in phase 5": {
		"idx_pipeline_simulations_user",
		"idx_pipeline_versions_pipeline_id", "idx_pipelines_enabled_cron", "idx_pipelines_tags",
		"idx_pipelines_version_id", "pipeline_dead_letters_subject_key", "pipeline_versions_pipeline_id_version_key",
	},
	"sinks, notifications, SLOs and log drains, reshaped in phase 6": {
		"idx_log_drain_cursors_behind", "idx_log_drain_feed_created", "idx_log_drains_enabled_created",
		"idx_notification_deliveries_dedupe_key", "idx_notification_deliveries_final", "idx_notification_deliveries_pending",
		"idx_notification_deliveries_processing_lease", "idx_webhook_deliveries_claim_lease",
		"idx_webhook_deliveries_claim_walk", "idx_webhook_deliveries_dedupe_key", "idx_webhook_deliveries_job_id",
		"idx_webhook_deliveries_pending", "idx_webhook_deliveries_pending_claim",
		"idx_webhook_deliveries_pending_retry", "idx_webhook_deliveries_queue", "idx_webhook_deliveries_run_id",
		"idx_webhook_deliveries_run_seq", "idx_webhook_deliveries_status", "idx_webhook_deliveries_status_created",
		"idx_webhook_deliveries_subscription_id", "idx_webhook_deliveries_url_dead",
		"job_slos_job_id_metric_window_hours_key",
	},
}

// schemaIndexesByProjectOnly is the indexes of an environment-level table that
// lead with project_id and not with environment_id after it, under why. An index
// led by environment_id cannot return a project's rows in the order or by the
// column the read below asks for.
var schemaIndexesByProjectOnly = map[string][]string{
	"a project-wide caller pages or ranges over the project's rows": {
		"idx_approval_routes_project", "idx_approvals_pending", "idx_approvals_project", "idx_batch_operations_project", "idx_billing_cost_events_project_created",
		"idx_cost_holds_project_open", "idx_enqueue_outbox_quarantined", "idx_event_export_dead_project",
		"idx_outbox_history_project", "idx_outbox_history_quarantined",
		"idx_runs_dead_letter", "idx_runs_finished", "idx_runs_pipeline_finished", "idx_runs_project_created",
		"idx_runs_project_state", "idx_runs_schedule", "idx_runs_workflow_created", "idx_workflow_run_waits_event", "idx_webhook_deliveries_project_created", "idx_webhook_deliveries_waiting", "idx_pipeline_dead_letters_project",
	},
	"read by the id of a run, job, pipeline or aggregate, which is in one environment": {
		"idx_billing_cost_events_project_run", "idx_canary_deployments_pipeline_latest",
		"idx_cost_reservations_project", "idx_event_outbox_backoff", "idx_run_parked_project",
		"idx_workflow_versions_endpoint", "idx_workflow_run_waits_child",
	},
	"an event and its key, which a project-wide sender reaches in every environment": {
		"idx_events_key", "idx_events_received", "idx_events_send_key", "idx_events_source", "idx_run_waits_matched_event", "idx_run_waits_open_key", "idx_run_waits_project_key",
		"idx_workflow_run_waits_event_key", "idx_workflow_run_waits_matched_event", "idx_workflow_run_waits_open_key",
	},
	"support grants, which only a project-wide caller lists": {
		"idx_support_grants_project_created",
	},
	"an environment table from before environment scoping, whose reads this order serves": {
		"idx_api_keys_project_active_created", "idx_api_keys_project_id", "idx_run_waits_project",
		"idx_jobs_project_enabled_created", "record_entries_project_action_id", "record_entries_project_actor_created",
		"record_entries_project_created", "record_entries_project_run_seq",
		"record_entries_project_subject_created",
	},
}

func TestSchemaIndexes(t *testing.T) {
	ctx := context.Background()

	t.Run("DB-051 an index of a tenant table leads with project_id or is listed", func(t *testing.T) {
		rows, err := testDB.Pool.Query(ctx, `
			SELECT i.relname
			FROM pg_index x
			JOIN pg_class i ON i.oid = x.indexrelid
			JOIN pg_class c ON c.oid = x.indrelid
			JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'project_id' AND NOT a.attisdropped
			WHERE c.relnamespace = 'public'::regnamespace AND NOT c.relispartition
			  AND NOT x.indisprimary AND x.indkey[0] <> a.attnum`)
		require.NoError(t, err)
		defer rows.Close()
		var found []string
		for rows.Next() {
			var name string
			require.NoError(t, rows.Scan(&name))
			found = append(found, name)
		}
		require.NoError(t, rows.Err())

		var listed []string
		for _, names := range schemaIndexesNotByProject {
			listed = append(listed, names...)
		}
		assert.ElementsMatch(t, found, listed)
	})

	t.Run("DB-051 an index of an environment table leads with project_id then environment_id or is listed", func(t *testing.T) {
		rows, err := testDB.Pool.Query(ctx, `
			SELECT i.relname
			FROM pg_index x
			JOIN pg_class i ON i.oid = x.indexrelid
			JOIN pg_class c ON c.oid = x.indrelid
			JOIN pg_attribute p ON p.attrelid = c.oid AND p.attname = 'project_id' AND NOT p.attisdropped
			JOIN pg_attribute e ON e.attrelid = c.oid AND e.attname = 'environment_id' AND NOT e.attisdropped
			WHERE c.relnamespace = 'public'::regnamespace AND NOT c.relispartition
			  AND NOT x.indisunique AND x.indkey[0] = p.attnum AND x.indkey[1] IS DISTINCT FROM e.attnum`)
		require.NoError(t, err)
		defer rows.Close()
		var found []string
		for rows.Next() {
			var name string
			require.NoError(t, rows.Scan(&name))
			found = append(found, name)
		}
		require.NoError(t, rows.Err())

		var listed []string
		for _, names := range schemaIndexesByProjectOnly {
			listed = append(listed, names...)
		}
		assert.ElementsMatch(t, found, listed)
	})
}
