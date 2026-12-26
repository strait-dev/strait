//go:build integration

package migrationlint_test

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// retiredTables are the tables whose features were removed: billing and plans, enterprise
// contracts, referrals, per-run compute usage, code deployments and preset recommendations.
var retiredTables = []string{
	"contract_reminder_sends", "sla_credits", "enterprise_contracts", "organization_addons",
	"sent_usage_reports", "processed_webhook_messages", "referrals", "organization_subscriptions",
	"usage_records", "run_compute_usage", "job_preset_recommendations", "code_deployments",
	"job_stats_hourly", "cost_stats_hourly",
}

// retiredNamePattern matches names that belong to removed features: Stripe, plans and tiers,
// invoices, entitlements, editions and the CDC (Sequin) tables.
var retiredNamePattern = regexp.MustCompile(`(?i)(stripe|invoice|entitle|plan_?tier|edition|sequin|wal_pipeline|billing)`)

// keptNames are names that match the pattern or hold a retired word but are live. Each entry
// carries the reason it stays.
var keptNames = []*regexp.Regexp{
	// The durable dedup for the cost recorder and the cost budgets read it (usage README).
	regexp.MustCompile(`^(idx_)?billing_cost_events`),
	regexp.MustCompile(`^billing_cost_events\.`),
	regexp.MustCompile(`^billing_cost_events_`),
}

func TestFinalSchemaRetiredNames(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	tdb, err := testutil.SetupSharedTestDB(ctx, migrationsRelPath, "migrationlint-retired-names")
	require.NoError(t, err)
	defer tdb.Cleanup(ctx)

	allNames := func() []string {
		rows, err := tdb.Pool.Query(ctx, `
			SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			 WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p', 'v', 'm', 'i', 'S')
			UNION ALL SELECT table_name || '.' || column_name FROM information_schema.columns WHERE table_schema = 'public'
			UNION ALL SELECT conname FROM pg_constraint WHERE connamespace = 'public'::regnamespace
			UNION ALL SELECT p.proname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'public'
			UNION ALL SELECT tgname FROM pg_trigger WHERE NOT tgisinternal`)
		require.NoError(t, err)
		defer rows.Close()
		var names []string
		for rows.Next() {
			var n string
			require.NoError(t, rows.Scan(&n))
			names = append(names, n)
		}
		require.NoError(t, rows.Err())
		return names
	}()
	require.NotEmpty(t, allNames)

	t.Run("TOOL-017 no table of a removed feature is left in the final schema", func(t *testing.T) {
		present := map[string]bool{}
		for _, n := range allNames {
			present[n] = true
		}
		var left []string
		for _, table := range retiredTables {
			if present[table] {
				left = append(left, table)
			}
		}
		assert.Empty(t, left, "retired tables still exist: %s", strings.Join(left, ", "))
	})

	t.Run("TOOL-017 no column of a removed feature is left in the final schema", func(t *testing.T) {
		present := map[string]bool{}
		for _, n := range allNames {
			present[n] = true
		}
		var left []string
		for _, col := range append(retiredUsageColumnNames(), "project_settings.plan_tier") {
			if present[col] {
				left = append(left, col)
			}
		}
		assert.Empty(t, left, "retired columns still exist: %s", strings.Join(left, ", "))
	})

	t.Run("TOOL-017 no table, column, index, constraint, function or trigger carries a retired name", func(t *testing.T) {
		var stale []string
	next:
		for _, n := range allNames {
			if !retiredNamePattern.MatchString(n) {
				continue
			}
			for _, kept := range keptNames {
				if kept.MatchString(n) {
					continue next
				}
			}
			stale = append(stale, n)
		}
		assert.Empty(t, stale, "names for removed features remain: %s", strings.Join(stale, ", "))
	})

	t.Run("TOOL-017 the scan finds a retired name when one is planted", func(t *testing.T) {
		_, err := tdb.Pool.Exec(ctx, `CREATE TABLE stripe_customers_probe (id text)`)
		require.NoError(t, err)
		t.Cleanup(func() { _, _ = tdb.Pool.Exec(ctx, `DROP TABLE IF EXISTS stripe_customers_probe`) })

		var found bool
		rows, err := tdb.Pool.Query(ctx, `SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relkind = 'r'`)
		require.NoError(t, err)
		defer rows.Close()
		for rows.Next() {
			var n string
			require.NoError(t, rows.Scan(&n))
			if retiredNamePattern.MatchString(n) {
				found = true
			}
		}
		require.NoError(t, rows.Err())
		assert.True(t, found, "a planted retired name must be matched by the pattern")
	})
}

func retiredUsageColumnNames() []string {
	return []string{
		"cost_stats_hourly.deprecated_token_count",
		"jobs.deprecated_agent_token_cap",
		"jobs.deprecated_agent_tool_call_cap",
		"jobs.deprecated_agent_iteration_cap",
		"jobs.deprecated_agent_allowed_tool_names",
		"jobs.deprecated_agent_blocked_tool_names",
		"job_versions.deprecated_agent_token_cap",
		"job_versions.deprecated_agent_tool_call_cap",
		"job_versions.deprecated_agent_iteration_cap",
		"job_versions.deprecated_agent_allowed_tool_names",
		"job_versions.deprecated_agent_blocked_tool_names",
		"project_settings.deprecated_agent_token_cap",
		"project_settings.deprecated_agent_tool_call_cap",
		"project_settings.deprecated_agent_iteration_cap",
	}
}
