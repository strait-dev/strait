//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The clauses that skiplocklint allows in cost_leases.go and cost_counters.go are not work
// claims. Each is there so that a path never waits for rows another transaction holds, and
// each test holds the rows and shows that the path goes on without them.
func TestCostRowsHeldByAnotherTransaction(t *testing.T) {
	ctx := context.Background()
	st := mustStore(t)
	system := store.NewSystemScope("usage-leases")

	lease := func(t *testing.T) (string, domain.UsageLeaseSlice, store.ProjectScope) {
		t.Helper()
		mustClean(t, ctx)
		project := &domain.Project{ID: newID(), OrgID: "org-" + newID(), Name: "Leased"}
		require.NoError(t, st.CreateProject(ctx, project))
		scope := scopedProject(project.ID)
		slice, err := st.GrantUsageLease(ctx, scope, domain.UsageLeaseGrant{
			Meter: domain.UsageMeterRuns, Day: domain.UsageDay(time.Now()), TTL: time.Hour,
		})
		require.NoError(t, err)
		return project.ID, slice, scope
	}

	t.Run("USE-036 counting goes on a free stripe when the others are held", func(t *testing.T) {
		_, slice, scope := lease(t)
		holder, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx, `SELECT stripe FROM usage_lease_stripes WHERE lease_id = $1 AND stripe <> 17 ORDER BY stripe FOR UPDATE`, slice.LeaseID)
		require.NoError(t, err)

		waitFor, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		spent, err := st.SpendUsageLease(waitFor, scope, slice.LeaseID, 3)

		require.NoError(t, err, "a held stripe made the count wait")
		assert.True(t, spent)
		var consumed int64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT consumed FROM usage_lease_stripes WHERE lease_id = $1 AND stripe = 17`, slice.LeaseID).Scan(&consumed))
		assert.EqualValues(t, 3, consumed)
	})

	t.Run("USE-036 a flush leaves a held stripe for the next flush", func(t *testing.T) {
		project, slice, scope := lease(t)
		for range 2 {
			spent, err := st.SpendUsageLease(ctx, scope, slice.LeaseID, 1)
			require.NoError(t, err)
			require.True(t, spent)
		}
		var held int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT stripe FROM usage_lease_stripes WHERE lease_id = $1 AND consumed > 0 ORDER BY stripe LIMIT 1`, slice.LeaseID).Scan(&held))
		holder, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx, `SELECT 1 FROM usage_lease_stripes WHERE lease_id = $1 AND stripe = $2 FOR UPDATE`, slice.LeaseID, held)
		require.NoError(t, err)
		daily := func() (n int64) {
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT COALESCE(sum(amount), 0) FROM usage_daily WHERE project_id = $1 AND meter = 'runs'`, project).Scan(&n))
			return n
		}

		waitFor, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, err = st.FlushUsageLeases(waitFor, system, []string{slice.LeaseID}, time.Hour)
		require.NoError(t, err, "a held stripe made the flush wait")
		afterFirst := daily()
		require.NoError(t, holder.Rollback(ctx))
		_, err = st.FlushUsageLeases(ctx, system, []string{slice.LeaseID}, time.Hour)
		require.NoError(t, err)

		assert.EqualValues(t, 2, daily(), "everything counted reaches the day once")
		assert.Less(t, afterFirst, int64(2), "the held stripe waited for the next flush")
	})

	stale := func(t *testing.T) (a, b *domain.JobRun, projectID string) {
		t.Helper()
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, st, newID())
		a, b = mustCreateRun(t, ctx, st, job), mustCreateRun(t, ctx, st, job)
		for _, run := range []*domain.JobRun{a, b} {
			// A claim generation the run never had, so the reservation counts for nothing.
			require.NoError(t, execSQL(ctx, `
				INSERT INTO cost_reservations (run_id, project_id, job_id, claim_generation, amount_microusd)
				SELECT id, project_id, definition_id, ready_generation + 5, 1 FROM runs WHERE id = $1`, run.ID))
		}
		return a, b, job.ProjectID
	}
	reservations := func(t *testing.T) (n int) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM cost_reservations`).Scan(&n))
		return n
	}

	t.Run("USE-056 an admission clears the stale reservations it can without waiting for a held one", func(t *testing.T) {
		a, _, project := stale(t)
		holder, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx, `SELECT 1 FROM cost_reservations WHERE run_id = $1 FOR UPDATE`, a.ID)
		require.NoError(t, err)

		waitFor, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		deleted, err := st.ExpireCostReservations(waitFor, scopedProject(project), false, "", time.Minute)

		require.NoError(t, err, "a held reservation made the admission wait")
		assert.EqualValues(t, 1, deleted)
		assert.Equal(t, 1, reservations(t), "the held one is left")
	})

	t.Run("USE-056 the sweep stops at a held reservation and finishes at the next one", func(t *testing.T) {
		a, _, _ := stale(t)
		holder, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx, `SELECT 1 FROM cost_reservations WHERE run_id = $1 FOR UPDATE`, a.ID)
		require.NoError(t, err)

		waitFor, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, err = st.DeleteStaleCostReservations(waitFor, system, time.Minute)
		require.NoError(t, err, "a held reservation made the sweep wait or fail")
		assert.Positive(t, reservations(t), "the batch with the held row is left")

		require.NoError(t, holder.Rollback(ctx))
		deleted, err := st.DeleteStaleCostReservations(ctx, system, time.Minute)
		require.NoError(t, err)
		assert.EqualValues(t, 2, deleted)
		assert.Zero(t, reservations(t))
	})

	t.Run("USE-036 reaping takes back an expired lease and folds what it counted", func(t *testing.T) {
		project, slice, scope := lease(t)
		spent, err := st.SpendUsageLease(ctx, scope, slice.LeaseID, 4)
		require.NoError(t, err)
		require.True(t, spent)
		require.NoError(t, execSQL(ctx, `UPDATE usage_leases SET expires_at = now() - interval '1 minute' WHERE id = $1`, slice.LeaseID))

		reaped, err := st.ReapUsageLeases(ctx, system, 10)

		require.NoError(t, err)
		assert.EqualValues(t, 1, reaped)
		var folded int64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT COALESCE(sum(amount), 0) FROM usage_daily WHERE project_id = $1 AND meter = 'runs'`, project).Scan(&folded))
		assert.EqualValues(t, 4, folded)
	})
}
