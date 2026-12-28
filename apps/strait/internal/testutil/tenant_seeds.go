package testutil

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TenantSeed inserts one row of a table under row level security, for the
// project that replaces {p}.
type TenantSeed struct{ Table, Insert string }

// TenantSeeds has one entry for every table under row level security, in an
// order that satisfies their references. A test fails when a protected table is
// missing here.
var TenantSeeds = []TenantSeed{
	{"api_keys", `INSERT INTO api_keys (project_id, name, key_hash, key_prefix) VALUES ('{p}', 'k', '{p}', 'pre')`},
	{"record_entries", `INSERT INTO record_entries (project_id, seq, action, data_hash, prev_hash, entry_hash) VALUES ('{p}', 1, 'a', 'd', 'p', 'e')`},
	{"record_heads", `INSERT INTO record_heads (project_id, last_hash) VALUES ('{p}', 'h')`},
	{"record_checkpoints", `INSERT INTO record_checkpoints (project_id, seq, entry_hash, kind) VALUES ('{p}', 1, 'e', 'verified')`},
	{"record_legal_holds", `INSERT INTO record_legal_holds (project_id, reason) VALUES ('{p}', 'r')`},
	{"environments", `INSERT INTO environments (id, project_id, name, slug) VALUES ('{env}', '{p}', 'e', 'e')`},
	{"secrets", `INSERT INTO secrets (project_id, environment_id, scope_kind, name, value_sealed, key_version) VALUES ('{p}', '{env}', 'environment', 'k', '\x00', 'v')`},
	{"connections", `INSERT INTO connections (project_id, environment_id, provider, external_account_id, tokens_sealed, key_version) VALUES ('{p}', '{env}', 'slack', 'a', '\x00', 'v')`},
	{"job_groups", `INSERT INTO job_groups (project_id, name, slug) VALUES ('{p}', 'g', 'g')`},
	{"jobs", `INSERT INTO jobs (id, project_id, name, slug, endpoint_url) VALUES ('{job}', '{p}', 'j', 'j', 'https://example.com')`},
	{"runs", `INSERT INTO runs (id, definition_id, project_id) VALUES ('{run}', '{job}', '{p}')`},
	{"run_attempts", `INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation) VALUES ('{run}', '{p}', 1, 1)`},
	{"run_slots", `INSERT INTO run_slots (run_id, project_id, definition_id, queue_name) VALUES ('{run}', '{p}', '{job}', 'default')`},
	{"run_cost_owed", `INSERT INTO run_cost_owed (run_id, project_id, worker_mode) VALUES ('{run}', '{p}', false)`},
	{"run_parked", `INSERT INTO run_parked (run_id, project_id, definition_id, concurrency_key, ready_generation, priority, run_created_at, queue_name, payload, released_at) VALUES ('{run}', '{p}', '{job}', '', 1, 0, now(), 'q', '{}', now())`},
	{"big_values", `INSERT INTO big_values (project_id, run_id, size_bytes, sha256, state, sweep_after) VALUES ('{p}', '{run}', 1, decode(repeat('00', 32), 'hex'), 'used', NULL)`},
	{"big_value_refs", `INSERT INTO big_value_refs (project_id, owner_kind, owner_id, value_id) VALUES ('{p}', 'run', '{run}', (SELECT id FROM big_values WHERE project_id = '{p}'))`},
	{"approval_settings", `INSERT INTO approval_settings (project_id) VALUES ('{p}')`},
	{"approval_routes", `INSERT INTO approval_routes (project_id, name, risk_tier, approvers, timeout_secs) VALUES ('{p}', 'r', 'write', '{u}', 60)`},
	{"approvals", `INSERT INTO approvals (project_id, run_id, pipeline_step_run_id, approvers) VALUES ('{p}', '{run}', uuidv7(), '{u}')`},
	{"approval_decisions", `INSERT INTO approval_decisions (project_id, approval_id, decided_by, decided_by_type, decision, reason_code, channel) VALUES ('{p}', (SELECT id FROM approvals WHERE project_id = '{p}'), 'u', 'user', 'approve', 'ok', 'dashboard')`},
	{"run_stats", `INSERT INTO run_stats (project_id, job_id, span_secs, bucket, outcome, latency_bin, runs, duration_secs_sum, duration_secs_min, duration_secs_max) VALUES ('{p}', '{job}', 3600, now(), 'completed', 0, 1, 1, 1, 1)`},
	{"endpoint_health_scores", `INSERT INTO endpoint_health_scores (endpoint_url) VALUES ('project:{p}:endpoint:' || repeat('0', 64))`},
	{"job_memory", `INSERT INTO job_memory (job_id, project_id, memory_key, value) VALUES ('{job}', '{p}', 'k', '1')`},
	{"job_slos", `INSERT INTO job_slos (id, job_id, project_id, metric, target, window_hours) VALUES ('{slo}', '{job}', '{p}', 'success_rate', 0.9, 24)`},
	{"job_slo_evaluations", `INSERT INTO job_slo_evaluations (slo_id, current_value, budget_remaining) VALUES ('{slo}', 1, 1)`},
	{"batch_operations", `INSERT INTO batch_operations (project_id, job_id, item_count) VALUES ('{p}', '{job}', 1)`},
	{"event_sources", `INSERT INTO event_sources (id, project_id, name) VALUES ('{source}', '{p}', 's')`},
	{"events", `INSERT INTO events (project_id, source_id) VALUES ('{p}', '{source}')`},
	// The insert of the event above counts it in the slot of its connection; the project keeps one row.
	{"project_event_counts", `WITH counted AS (DELETE FROM project_event_counts WHERE project_id = '{p}' RETURNING stored)
		INSERT INTO project_event_counts (project_id, slot, stored) SELECT '{p}', 0, COALESCE(sum(stored), 0) FROM counted`},
	{"event_subscriptions", `INSERT INTO event_subscriptions (source_id, target_type, target_id) VALUES ('{source}', 'job', '{job}')`},
	{"run_waits", `INSERT INTO run_waits (id, event_key, project_id, source_type, expires_at) VALUES ('evt:{p}', '{p}', '{p}', 'job_run', now() + interval '1 hour')`},
	{"workflows", `INSERT INTO workflows (id, project_id, slug) VALUES ('{workflow}', '{p}', 'w')`},
	{"workflow_endpoints", `INSERT INTO workflow_endpoints (id, project_id, url, signing_secret) VALUES ('{wfendpoint}', '{p}', 'https://example.com/wf', 's')`},
	{"workflow_versions", `INSERT INTO workflow_versions (project_id, workflow_id, code_version, definition_hash, name, max_attempts, dispatch_mode, endpoint_id, queue_name, protocol_version) VALUES ('{p}', '{workflow}', 'v1', decode(repeat('00', 32), 'hex'), 'w', 1, 'http', '{wfendpoint}', 'default', '1')`},
	{"workflow_run_steps", `INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, branch, name, kind, state) VALUES ('{run}', uuidv7(), '{p}', 1, 1, '', 's', 'run', 'completed')`},
	{"workflow_cleanups", `INSERT INTO workflow_cleanups (parent_run_id, cleanup_run_id, project_id) VALUES ('{run}', uuidv7(), '{p}')`},
	{"workflow_run_pauses", `INSERT INTO workflow_run_pauses (run_id, project_id, ready_generation, waits_resolved) VALUES ('{run}', '{p}', 1, 0)`},
	{"workflow_run_waits", `INSERT INTO workflow_run_waits (run_id, step_key, project_id, environment_id, kind, due_at) VALUES ('{run}', uuidv7(), '{p}', '{env}', 'sleep', now())`},
	{"log_drains", `INSERT INTO log_drains (project_id, name, endpoint_url) VALUES ('{p}', 'd', 'https://example.com')`},
	{"log_drain_cursors", `INSERT INTO log_drain_cursors (project_id, drain_id) VALUES ('{p}', (SELECT id FROM log_drains WHERE project_id = '{p}'))`},
	{"log_drain_feed", `INSERT INTO log_drain_feed (project_id, run_id) VALUES ('{p}', uuidv7())`},
	{"notification_channels", `INSERT INTO notification_channels (id, project_id, channel_type, name, config) VALUES ('{channel}', '{p}', 'webhook', 'c', '\x00')`},
	{"notification_deliveries", `INSERT INTO notification_deliveries (channel_id, project_id, event_type) VALUES ('{channel}', '{p}', 'run.completed')`},
	{"support_grants", `INSERT INTO support_grants (project_id, name, key_hash, key_prefix, created_by, expires_at) VALUES ('{p}', 'g', '{p}', 'pre', 'u', now() + interval '1 hour')`},
	{"resource_policies", `INSERT INTO resource_policies (project_id, resource_type, resource_id, user_id) VALUES ('{p}', 'job', '{job}', 'u')`},
	{"tag_policies", `INSERT INTO tag_policies (project_id, resource_type, user_id, tag_key) VALUES ('{p}', 'job', 'u', 'k')`},
	{"trigger_keys", `INSERT INTO trigger_keys (project_id, scope_kind, scope_id, key, run_id, expires_at) VALUES ('{p}', 'job', '{job}', 'k', uuidv7(), now() + interval '1 hour')`},
	{"webhook_deliveries", `INSERT INTO webhook_deliveries (webhook_url, project_id) VALUES ('https://example.com', '{p}')`},
	{"webhook_subscriptions", `INSERT INTO webhook_subscriptions (project_id, webhook_url, secret) VALUES ('{p}', 'https://example.com', 's')`},
	{"webhook_url_reviews", `INSERT INTO webhook_url_reviews (project_id, enabled_by) VALUES ('{p}', 'u')`},
	{"project_webhook_secrets", `INSERT INTO project_webhook_secrets (project_id, secret) VALUES ('{p}', 's')`},
	{"worker_signing_secrets", `INSERT INTO worker_signing_secrets (project_id, secret) VALUES ('{p}', 's')`},
	{"webhook_url_approvals", `INSERT INTO webhook_url_approvals (project_id, url_hash, approved_by) VALUES ('{p}', webhook_url_hash('https://example.com'), 'u')`},
	{"pipeline_policies", `INSERT INTO pipeline_policies (project_id) VALUES ('{p}')`},
	{"pipelines", `INSERT INTO pipelines (id, project_id, name, slug) VALUES ('{pipeline}', '{p}', 'w', 'w')`},
	{"pipeline_versions", `INSERT INTO pipeline_versions (id, pipeline_id, version, project_id, version_id, definition) VALUES ('{pipeline}:v1', '{pipeline}', 1, '{p}', uuidv7(), jsonb_build_object('name', 'w', 'slug', 'w', 'steps', jsonb_build_array(jsonb_build_object('id', uuidv7(), 'step_ref', 'a', 'job_id', '{job}'))))`},
	{"pipeline_undo_waits", `INSERT INTO pipeline_undo_waits (run_id, project_id, waits_for_undo_of) VALUES ('{run}', '{p}', uuidv7())`},
	{"schedules", `INSERT INTO schedules (target_kind, target_id, project_id, name, cron, next_fire_at) VALUES ('job', '{job}', '{p}', 's', '@daily', now())`},
	{"timers", `INSERT INTO timers (kind, subject_id, project_id, fire_at) VALUES ('sleep', '{p}', '{p}', now() + interval '1 hour')`},
	{"pipeline_dead_letters", `INSERT INTO pipeline_dead_letters (project_id, kind, subject_id, attempts, last_error) VALUES ('{p}', 'sleep', '{p}', 11, 'failed')`},
	{"event_export_dead", `INSERT INTO event_export_dead (event_id, project_id, topic, payload, error) VALUES (uuidv7(), '{p}', 'run.created', '{}', 'refused')`},
	{"event_sink_owed", `INSERT INTO event_sink_owed (event_id, sink, project_id, aggregate_type, aggregate_id, seq, next_attempt_at) VALUES (uuidv7(), 'webhook deliveries', '{p}', 'run', '{run}', 1, now())`},
	{"project_roles", `INSERT INTO project_roles (id, project_id, name) VALUES ('{role}', '{p}', 'r')`},
	{"project_member_roles", `INSERT INTO project_member_roles (project_id, user_id, role_id) VALUES ('{p}', 'u', '{role}')`},
	{"oidc_claim_mappings", `INSERT INTO oidc_claim_mappings (project_id, claim_name, claim_value, role_id) VALUES ('{p}', 'c', 'v', '{role}')`},
	{"project_rate_limits", `INSERT INTO project_rate_limits (project_id) VALUES ('{p}')`},
	{"project_settings", `INSERT INTO project_settings (project_id) VALUES ('{p}')`},
	{"project_tombstones", `INSERT INTO project_tombstones (project_id) VALUES ('{p}')`},
	{"idempotency_keys", `INSERT INTO idempotency_keys (project_id, key) VALUES ('{p}', 'k')`},
	{"canary_deployments", `INSERT INTO canary_deployments (project_id, job_id, source_version, target_version) VALUES ('{p}', '{job}', 1, 2)`},
	{"deployment_versions", `INSERT INTO deployment_versions (project_id, environment, runtime, artifact_uri) VALUES ('{p}', 'e', 'r', 'a')`},
	{"job_versions", `INSERT INTO job_versions (job_id, project_id, version, name, slug, endpoint_url, max_attempts, timeout_secs) VALUES ('{job}', '{p}', 99, 'j', 'j', 'https://example.com', 1, 1)`},
	{"pipeline_simulations", `INSERT INTO pipeline_simulations (pipeline_id, project_id, user_id, result) VALUES ('{pipeline}', '{p}', 'u', '{}')`},
	{"batch_buffer", `INSERT INTO batch_buffer (job_id, project_id, payload) VALUES ('{job}', '{p}', '{}')`},
	{"debounce_pending", `INSERT INTO debounce_pending (job_id, project_id, fire_at) VALUES ('{job}', '{p}', now())`},
	{"enqueue_outbox", `INSERT INTO enqueue_outbox (project_id, job_id) VALUES ('{p}', '{job}')`},
	{"enqueue_outbox_history", `INSERT INTO enqueue_outbox_history (project_id, job_id) VALUES ('{p}', '{job}')`},
	{"workers", `INSERT INTO workers (id, project_id) VALUES ('{p}', '{p}')`},
	{"worker_tasks", `INSERT INTO worker_tasks (worker_id, run_id, project_id) VALUES ('{p}', '{run}', '{p}')`},
	{"audit_events_deadletter", `INSERT INTO audit_events_deadletter (project_id, action, resource_type) VALUES ('{p}', 'a', 'r')`},
	{"audit_signing_keys", `INSERT INTO audit_signing_keys (project_id, rotation_epoch, key_material) VALUES ('{p}', 1, decode(repeat('00', 32), 'hex'))`},
	{"billing_cost_events", `INSERT INTO billing_cost_events (idempotency_key, org_id, project_id, period_date, dispatch_mode, compute_cost_microusd) VALUES ('{p}', 'o', '{p}', current_date, 'm', 1)`},
	{"cost_budgets", `INSERT INTO cost_budgets (project_id, scope_kind, period, limit_microusd, on_breach) VALUES ('{p}', 'project', 'day', 1, 'warn')`},
	{"cost_holds", `INSERT INTO cost_holds (run_id, project_id, job_id, budget_ids, reason) VALUES ('{run}', '{p}', '{job}', '{}', 'r')`},
	{"cost_reservations", `INSERT INTO cost_reservations (run_id, project_id, job_id, claim_generation, amount_microusd) VALUES ('{run}', '{p}', '{job}', 1, 1)`},
	{"usage_daily", `INSERT INTO usage_daily (project_id, day, meter) VALUES ('{p}', current_date, 'runs')`},
	{"usage_leases", `INSERT INTO usage_leases (project_id, meter, day, expires_at) VALUES ('{p}', 'runs', current_date, now() + interval '1 hour')`},
	// Last: the seeds above publish events of their own, and each table is
	// expected to hold one row per project.
	{"event_outbox", `WITH captured AS (DELETE FROM event_outbox WHERE project_id = '{p}')
		INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload) VALUES ('{p}', 'run.created', 'run', 'seed', '{}')`},
}

// SQL is the insert of the seed for projectID.
func (s TenantSeed) SQL(projectID string) string {
	return tenantMarkers(projectID).Replace(s.Insert)
}

func tenantMarkers(projectID string) *strings.Replacer {
	return strings.NewReplacer(
		"{p}", projectID,
		"{env}", ID("rls-env-"+projectID),
		"{job}", ID("rls-job-"+projectID),
		"{run}", ID("rls-run-"+projectID),
		"{slo}", ID("rls-slo-"+projectID),
		"{source}", ID("rls-source-"+projectID),
		"{channel}", ID("rls-channel-"+projectID),
		"{pipeline}", ID("rls-pipeline-"+projectID),
		"{role}", ID("rls-role-"+projectID),
		"{workflow}", ID("rls-workflow-"+projectID),
		"{wfendpoint}", ID("rls-wfendpoint-"+projectID),
	)
}

// SeedTenantRows gives projectID one row in every table of TenantSeeds. db must
// not be held by row level security.
func SeedTenantRows(ctx context.Context, db *pgxpool.Pool, projectID string) error {
	for _, seed := range TenantSeeds {
		if _, err := db.Exec(ctx, seed.SQL(projectID)); err != nil {
			return fmt.Errorf("seed %s: %w", seed.Table, err)
		}
	}
	return nil
}
