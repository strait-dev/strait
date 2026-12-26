//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// The cost and lease paths never claim work from a queue, and none of them skips a locked row.
// Each test holds rows another transaction would hold and shows how the path behaves: which
// ones it waits for, and which it gives up on without failing the caller.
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

	t.Run("USE-036 a connection counts on its own shard and does not wait for the others", func(t *testing.T) {
		_, slice, scope := lease(t)
		counter, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = counter.Rollback(ctx) }()
		var own int
		require.NoError(t, counter.QueryRow(ctx, `SELECT pg_backend_pid() % 64`).Scan(&own))

		holder, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx,
			`SELECT shard FROM usage_lease_shards WHERE lease_id = $1 AND shard <> $2 ORDER BY shard FOR UPDATE`, slice.LeaseID, own)
		require.NoError(t, err)

		waitFor, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		spent, err := store.New(counter).SpendUsageLease(waitFor, scope, slice.LeaseID, 3)

		require.NoError(t, err, "shards held by other connections made the count wait")
		assert.True(t, spent)
		require.NoError(t, counter.Commit(ctx))
		var consumed int64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT consumed FROM usage_lease_shards WHERE lease_id = $1 AND shard = $2`, slice.LeaseID, own).Scan(&consumed))
		assert.EqualValues(t, 3, consumed)
	})

	t.Run("USE-036 a flush waits for a shard being counted into and then moves what it counted", func(t *testing.T) {
		project, slice, scope := lease(t)
		for range 2 {
			spent, err := st.SpendUsageLease(ctx, scope, slice.LeaseID, 1)
			require.NoError(t, err)
			require.True(t, spent)
		}
		var held int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT shard FROM usage_lease_shards WHERE lease_id = $1 AND consumed > 0 ORDER BY shard LIMIT 1`, slice.LeaseID).Scan(&held))
		holder, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx,
			`UPDATE usage_lease_shards SET consumed = consumed + 5 WHERE lease_id = $1 AND shard = $2`, slice.LeaseID, held)
		require.NoError(t, err)
		daily := func() (n int64) {
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT COALESCE(sum(amount), 0) FROM usage_daily WHERE project_id = $1 AND meter = 'runs'`, project).Scan(&n))
			return n
		}

		flushed := make(chan error, 1)
		go func() {
			waitFor, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			_, err := st.FlushUsageLeases(waitFor, system, []string{slice.LeaseID}, time.Hour)
			flushed <- err
		}()
		select {
		case err := <-flushed:
			t.Fatalf("the flush did not wait for the transaction counting into the shard: %v", err)
		case <-time.After(300 * time.Millisecond):
		}
		require.NoError(t, holder.Commit(ctx))
		require.NoError(t, <-flushed)

		assert.EqualValues(t, 7, daily(), "what the transaction counted reaches the day with the rest")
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

	t.Run("USE-056 an admission does not wait for a held stale reservation and its transaction goes on", func(t *testing.T) {
		a, _, project := stale(t)
		holder, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx, `SELECT 1 FROM cost_reservations WHERE run_id = $1 FOR UPDATE`, a.ID)
		require.NoError(t, err)

		waitFor, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		var deleted int64
		err = st.RunInTx(waitFor, func(ctx context.Context, q *store.Queries) error {
			var err error
			deleted, err = q.ExpireCostReservations(ctx, scopedProject(project), false, "", time.Minute)
			if err != nil {
				return err
			}
			// The statement that met the held row failed alone: the transaction can still run.
			_, err = q.ExpireCostReservations(ctx, scopedProject(project), false, "", time.Minute)
			return err
		})

		require.NoError(t, err, "a held reservation made the admission wait or fail")
		assert.EqualValues(t, 0, deleted, "nothing is deleted while a stale reservation is held")
		assert.Equal(t, 2, reservations(t))

		require.NoError(t, holder.Rollback(ctx))
		deleted, err = st.ExpireCostReservations(ctx, scopedProject(project), false, "", time.Minute)
		require.NoError(t, err)
		assert.EqualValues(t, 2, deleted)
	})

	t.Run("USE-209 the sweep leaves a held reservation and deletes the others", func(t *testing.T) {
		held, free, _ := stale(t)
		holder, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx, `SELECT 1 FROM cost_reservations WHERE run_id = $1 FOR UPDATE`, held.ID)
		require.NoError(t, err)

		waitFor, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		deleted, err := st.DeleteStaleCostReservations(waitFor, system, time.Minute)
		require.NoError(t, err, "a held reservation made the sweep wait or fail")
		assert.EqualValues(t, 1, deleted)
		var left string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT run_id::text FROM cost_reservations`).Scan(&left))
		assert.Equal(t, held.ID, left, "the reservation of run %s is free", free.ID)

		require.NoError(t, holder.Rollback(ctx))
		deleted, err = st.DeleteStaleCostReservations(ctx, system, time.Minute)
		require.NoError(t, err)
		assert.EqualValues(t, 1, deleted)
		assert.Zero(t, reservations(t))
	})

	t.Run("USE-209 the sweep goes through every batch past held rows and keeps a reservation that counts", func(t *testing.T) {
		run, _, _ := stale(t)
		// More than two batches of the sweep.
		require.NoError(t, execSQL(ctx, `
			WITH more AS (
				INSERT INTO runs (id, project_id, kind, definition_id, version_id, state, attempt, max_attempts, queue_name,
					dispatch_mode, payload, triggered_by)
				SELECT gen_random_uuid(), project_id, kind, definition_id, version_id, state, attempt, max_attempts, queue_name,
					dispatch_mode, payload, triggered_by FROM runs, generate_series(1, 1100) WHERE id = $1
				RETURNING id, project_id, definition_id, ready_generation
			)
			INSERT INTO cost_reservations (run_id, project_id, job_id, claim_generation, amount_microusd)
			SELECT id, project_id, definition_id, ready_generation + 5, 1 FROM more`, run.ID))
		holder, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx, `SELECT 1 FROM cost_reservations WHERE run_id IN (
			SELECT run_id FROM (SELECT run_id, row_number() OVER (ORDER BY run_id) AS n FROM cost_reservations) r
			WHERE n IN (1, 2, 700)) FOR UPDATE`)
		require.NoError(t, err)
		var counts string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			UPDATE cost_reservations r SET claim_generation = u.ready_generation FROM runs u
			WHERE u.id = r.run_id AND r.run_id = (SELECT run_id FROM cost_reservations ORDER BY run_id OFFSET 10 LIMIT 1)
			RETURNING r.run_id::text`).Scan(&counts))

		deleted, err := st.DeleteStaleCostReservations(ctx, system, time.Minute)

		require.NoError(t, err)
		assert.EqualValues(t, 1102-4, deleted)
		assert.Equal(t, 4, reservations(t), "the three held ones and the one that counts")
		require.NoError(t, holder.Rollback(ctx))
		deleted, err = st.DeleteStaleCostReservations(ctx, system, time.Minute)
		require.NoError(t, err)
		assert.EqualValues(t, 3, deleted)
		var left string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT run_id::text FROM cost_reservations`).Scan(&left))
		assert.Equal(t, counts, left)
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
