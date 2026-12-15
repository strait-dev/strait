//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

const beforeCostBudgetCounters = 22

// TestCostBudgetCountersMigration pins the backfill: budgets that exist when the counters
// arrive start with what the ledger and the reservations say for the current window.
func TestCostBudgetCountersMigration(t *testing.T) {
	ctx := context.Background()

	t.Run("USE-063 USE-128 existing budgets are filled for the current window in their timezone", func(t *testing.T) {
		pool, connStr := blankDatabase(t)
		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, embeddedUpTo(t, beforeCostBudgetCounters))))

		org, project, sibling := "org-"+uuid.NewString(), uuid.NewString(), uuid.NewString()
		_, err := pool.Exec(ctx, `INSERT INTO organizations (external_ref, timezone) VALUES ($1, 'Asia/Tokyo')`, org)
		require.NoError(t, err)
		for _, id := range []string{project, sibling} {
			_, err = pool.Exec(ctx, `INSERT INTO projects (id, org_id, name) VALUES ($1, org_id_of($2), 'p')`, id, org)
			require.NoError(t, err)
		}
		// Plain SQL: the store's inserts write columns and tables that later versions add or rename.
		jobID, runID := uuid.NewString(), uuid.NewString()
		_, err = pool.Exec(ctx, `INSERT INTO jobs (id, project_id, name, slug, endpoint_url) VALUES ($1, $2, 'j', 'j', 'https://example.com')`,
			jobID, project)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, `INSERT INTO runs (id, project_id, definition_id, state) VALUES ($1, $2, $3, 'running')`,
			runID, project, jobID)
		require.NoError(t, err)

		var projectMonth, jobDay, runBudget, orgDay string
		insert := `INSERT INTO cost_budgets (project_id, scope_kind, scope_id, period, limit_microusd, on_breach)
			VALUES ($1, $2, $3, $4, 1000, 'block') RETURNING id::text`
		require.NoError(t, pool.QueryRow(ctx, insert, project, "project", nil, "month").Scan(&projectMonth))
		require.NoError(t, pool.QueryRow(ctx, insert, project, "job", jobID, "day").Scan(&jobDay))
		require.NoError(t, pool.QueryRow(ctx, insert, project, "project", nil, "run").Scan(&runBudget))
		require.NoError(t, pool.QueryRow(ctx, `
			INSERT INTO cost_budgets (org_id, scope_kind, period, limit_microusd, on_breach)
			VALUES (org_id_of($1), 'organization', 'day', 1000, 'block') RETURNING id::text`, org).Scan(&orgDay))

		spend := func(key, projectID string, jobID any, amount int64, at string) {
			_, err := pool.Exec(ctx, `
				INSERT INTO billing_cost_events (idempotency_key, org_id, project_id, period_date, dispatch_mode,
					compute_cost_microusd, created_at, job_id)
				VALUES ($1, $2, $3, current_date, 'http', $4, `+at+`, $5)`, key, org, projectID, amount, jobID)
			require.NoError(t, err)
		}
		spend("now", project, jobID, 10, "now()")
		spend("other job", project, nil, 7, "now()")
		spend("sibling", sibling, nil, 5, "now()")
		spend("long ago", project, jobID, 1000, "now() - interval '2 months'")
		spend("start of the Tokyo day", sibling, nil, 100,
			"date_trunc('day', now() AT TIME ZONE 'Asia/Tokyo') AT TIME ZONE 'Asia/Tokyo'")
		spend("end of the Tokyo day before", sibling, nil, 200,
			"date_trunc('day', now() AT TIME ZONE 'Asia/Tokyo') AT TIME ZONE 'Asia/Tokyo' - interval '1 microsecond'")
		_, err = pool.Exec(ctx, `
			INSERT INTO cost_reservations (run_id, project_id, job_id, claim_generation, amount_microusd)
			VALUES ($1, $2, $3, 1, 20)`, runID, project, jobID)
		require.NoError(t, err)

		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, nil)))

		type counter struct{ spent, reserved int64 }
		read := func(budgetID string) counter {
			var c counter
			require.NoError(t, pool.QueryRow(ctx,
				`SELECT spent_microusd, reserved_microusd FROM cost_budget_counters WHERE budget_id = $1`,
				budgetID).Scan(&c.spent, &c.reserved))
			return c
		}
		assert.Equal(t, counter{spent: 17, reserved: 20}, read(projectMonth))
		assert.Equal(t, counter{spent: 10, reserved: 20}, read(jobDay))
		assert.Equal(t, counter{spent: 10 + 7 + 5 + 100, reserved: 20}, read(orgDay))
		var runCounters int
		require.NoError(t, pool.QueryRow(ctx,
			`SELECT COUNT(*) FROM cost_budget_counters WHERE budget_id = $1`, runBudget).Scan(&runCounters))
		assert.Zero(t, runCounters, "a run budget is summed from the run's own rows")

		var timezone string
		require.NoError(t, pool.QueryRow(ctx,
			`SELECT timezone FROM cost_budget_counters WHERE budget_id = $1`, orgDay).Scan(&timezone))
		assert.Equal(t, "Asia/Tokyo", timezone)
	})
}
