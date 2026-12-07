//go:build integration

package store_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"strait/internal/testutil"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rlsSeeds writes one row into every table that has a tenant policy, in foreign
// key order. {p} is the project id; the other markers are ids derived from it.
var rlsSeeds = []struct{ table, insert string }{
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
	{"run_parked", `INSERT INTO run_parked (run_id, project_id, definition_id, concurrency_key, ready_generation, priority, run_created_at, queue_name, payload) VALUES ('{run}', '{p}', '{job}', '', 1, 0, now(), 'q', '{}')`},
	{"job_run_stats", `INSERT INTO job_run_stats (project_id, job_id, span_secs, bucket, outcome, latency_bin, runs, duration_secs_sum, duration_secs_min, duration_secs_max) VALUES ('{p}', '{job}', 3600, now(), 'completed', 0, 1, 1, 1, 1)`},
	{"job_memory", `INSERT INTO job_memory (job_id, project_id, memory_key, value) VALUES ('{job}', '{p}', 'k', '1')`},
	{"job_slos", `INSERT INTO job_slos (id, job_id, project_id, metric, target, window_hours) VALUES ('{slo}', '{job}', '{p}', 'success_rate', 0.9, 24)`},
	{"job_slo_evaluations", `INSERT INTO job_slo_evaluations (slo_id, current_value, budget_remaining) VALUES ('{slo}', 1, 1)`},
	{"batch_operations", `INSERT INTO batch_operations (project_id, job_id, item_count) VALUES ('{p}', '{job}', 1)`},
	{"cost_stats_hourly", `INSERT INTO cost_stats_hourly (project_id, hour) VALUES ('{p}', date_trunc('hour', now()))`},
	{"event_sources", `INSERT INTO event_sources (id, project_id, name) VALUES ('{source}', '{p}', 's')`},
	{"events", `INSERT INTO events (project_id, source_id) VALUES ('{p}', '{source}')`},
	{"event_subscriptions", `INSERT INTO event_subscriptions (source_id, target_type, target_id) VALUES ('{source}', 'job', '{job}')`},
	{"event_triggers", `INSERT INTO event_triggers (id, event_key, project_id, source_type, expires_at) VALUES ('evt:{p}', '{p}', '{p}', 'job_run', now() + interval '1 hour')`},
	{"log_drains", `INSERT INTO log_drains (project_id, name, endpoint_url) VALUES ('{p}', 'd', 'https://example.com')`},
	{"log_drain_cursors", `INSERT INTO log_drain_cursors (project_id, drain_id) SELECT project_id, id FROM log_drains WHERE project_id = '{p}'`},
	{"log_drain_feed", `INSERT INTO log_drain_feed (project_id, run_id) VALUES ('{p}', uuidv7())`},
	{"notification_channels", `INSERT INTO notification_channels (id, project_id, channel_type, name, config) VALUES ('{channel}', '{p}', 'webhook', 'c', '\x00')`},
	{"notification_deliveries", `INSERT INTO notification_deliveries (channel_id, project_id, event_type) VALUES ('{channel}', '{p}', 'run.completed')`},
	{"resource_policies", `INSERT INTO resource_policies (project_id, resource_type, resource_id, user_id) VALUES ('{p}', 'job', '{job}', 'u')`},
	{"tag_policies", `INSERT INTO tag_policies (project_id, resource_type, user_id, tag_key) VALUES ('{p}', 'job', 'u', 'k')`},
	{"trigger_keys", `INSERT INTO trigger_keys (project_id, scope_kind, scope_id, key, run_id, expires_at) VALUES ('{p}', 'job', '{job}', 'k', uuidv7(), now() + interval '1 hour')`},
	{"webhook_deliveries", `INSERT INTO webhook_deliveries (webhook_url, project_id) VALUES ('https://example.com', '{p}')`},
	{"webhook_subscriptions", `INSERT INTO webhook_subscriptions (project_id, webhook_url, secret) VALUES ('{p}', 'https://example.com', 's')`},
	{"workflow_policies", `INSERT INTO workflow_policies (project_id) VALUES ('{p}')`},
	{"workflows", `INSERT INTO workflows (id, project_id, name, slug) VALUES ('{workflow}', '{p}', 'w', 'w')`},
	{"workflow_steps", `INSERT INTO workflow_steps (workflow_id, step_ref, job_id) VALUES ('{workflow}', 'a', '{job}')`},
	{"workflow_versions", `INSERT INTO workflow_versions (id, workflow_id, version, project_id, name, slug, enabled, timeout_secs, max_concurrent_runs) VALUES ('{workflow}:v1', '{workflow}', 1, '{p}', 'w', 'w', true, 0, 0)`},
	{"workflow_version_steps", `INSERT INTO workflow_version_steps (id, workflow_version_id, step_ref, job_id) VALUES ('{workflow}:v1:a', '{workflow}:v1', 'a', '{job}')`},
	{"workflow_runs", `INSERT INTO workflow_runs (workflow_id, project_id) VALUES ('{workflow}', '{p}')`},
	{"schedules", `INSERT INTO schedules (target_kind, target_id, project_id, next_fire_at) VALUES ('job', '{job}', '{p}', now())`},
	{"event_export_dead", `INSERT INTO event_export_dead (event_id, project_id, topic, payload, error) VALUES (uuidv7(), '{p}', 'run.created', '{}', 'refused')`},
	// Last: the seeds above publish events of their own, and each table is
	// expected to hold one row per project.
	{"event_outbox", `WITH captured AS (DELETE FROM event_outbox WHERE project_id = '{p}')
		INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload) VALUES ('{p}', 'run.created', 'run', 'seed', '{}')`},
}

func seedRLSProject(t *testing.T, ctx context.Context, projectID string) {
	t.Helper()
	markers := strings.NewReplacer(
		"{p}", projectID,
		"{env}", testutil.ID("rls-env-"+projectID),
		"{job}", testutil.ID("rls-job-"+projectID),
		"{run}", testutil.ID("rls-run-"+projectID),
		"{slo}", testutil.ID("rls-slo-"+projectID),
		"{source}", testutil.ID("rls-source-"+projectID),
		"{channel}", testutil.ID("rls-channel-"+projectID),
		"{workflow}", testutil.ID("rls-workflow-"+projectID),
	)
	for _, seed := range rlsSeeds {
		_, err := testDB.Pool.Exec(ctx, markers.Replace(seed.insert))
		require.NoError(t, err, seed.table)
	}
}

// The seed list must name every protected table, so a new policy cannot arrive
// without a cross-project read check.
func TestRLSSeedsCoverEveryProtectedTable(t *testing.T) {
	ctx := context.Background()
	rows, err := testDB.Pool.Query(ctx, `
		SELECT relname FROM pg_class
		WHERE relnamespace = 'public'::regnamespace AND relrowsecurity AND NOT relispartition
		ORDER BY relname`)
	require.NoError(t, err)
	defer rows.Close()
	var protected []string
	for rows.Next() {
		var table string
		require.NoError(t, rows.Scan(&table))
		protected = append(protected, table)
	}
	require.NoError(t, rows.Err())

	seeded := make([]string, 0, len(rlsSeeds))
	for _, seed := range rlsSeeds {
		seeded = append(seeded, seed.table)
	}
	slices.Sort(seeded)
	assert.Equal(t, protected, seeded)
}

// Every tenant policy shows a project its own row and no other, shows every row
// only to the empty setting, and shows nothing to a setting that names no
// project: a value that is not a uuid, the nil uuid, or no setting at all.
func TestRLSEveryPolicyIsolatesProjects(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	tables := make([]string, 0, len(rlsSeeds))
	for _, seed := range rlsSeeds {
		tables = append(tables, seed.table)
	}
	// Some of these tables have no foreign key for the cleanup to cascade along.
	_, err := testDB.Pool.Exec(ctx, "TRUNCATE "+strings.Join(tables, ", ")+" CASCADE")
	require.NoError(t, err)

	projA := uuid.Must(uuid.NewV7()).String()
	projB := uuid.Must(uuid.NewV7()).String()
	visible := func(t *testing.T, projectID, table string) int {
		t.Helper()
		return countAsProject(t, ctx, testDB.Pool, projectID, "SELECT count(*) FROM "+table)
	}

	// With only A's rows present, what A sees is A's and B sees none of it.
	seedRLSProject(t, ctx, projA)
	for _, table := range tables {
		assert.Equal(t, 1, visible(t, projA, table), "%s: owner", table)
		assert.Equal(t, 0, visible(t, projB, table), "%s: other project", table)
	}

	seedRLSProject(t, ctx, projB)

	// A connection that never set the project reads the setting as NULL.
	fresh, err := pgx.ConnectConfig(ctx, testDB.Pool.Config().ConnConfig.Copy())
	require.NoError(t, err)
	t.Cleanup(func() { _ = fresh.Close(ctx) })
	_, err = fresh.Exec(ctx, "SET ROLE strait_app")
	require.NoError(t, err)

	for _, table := range tables {
		t.Run(table, func(t *testing.T) {
			assert.Equal(t, 1, visible(t, projA, table), "project A")
			assert.Equal(t, 1, visible(t, projB, table), "project B")
			assert.Equal(t, 2, visible(t, "", table), "empty setting")
			assert.Equal(t, 0, visible(t, "not-a-uuid", table), "malformed setting")
			assert.Equal(t, 0, visible(t, uuid.Nil.String(), table), "nil uuid setting")

			var unset int
			require.NoError(t, fresh.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&unset))
			assert.Equal(t, 0, unset, "setting never set")
		})
	}
}

// A project cannot write a row for another project.
func TestRLSRejectsCrossProjectWrite(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	projA := uuid.Must(uuid.NewV7()).String()
	projB := uuid.Must(uuid.NewV7()).String()

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, "SELECT set_config('app.current_project_id', $1, true)", projA)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "SET LOCAL ROLE strait_app")
	require.NoError(t, err)

	_, err = tx.Exec(ctx, `INSERT INTO environments (project_id, name, slug) VALUES ($1, 'e', 'e')`, projB)
	require.ErrorContains(t, err, "row-level security")
}
