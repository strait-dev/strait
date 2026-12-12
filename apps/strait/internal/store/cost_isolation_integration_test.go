//go:build integration

package store_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

const isolationCostGrace = time.Minute

// isolationCostRun creates a queued run of a new job in the owner's project.
func isolationCostRun(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) *domain.JobRun {
	t.Helper()
	job := mustCreateJob(t, ctx, q, owner.ProjectID())
	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: owner.ProjectID()}
	require.NoError(t, q.CreateRun(ctx, run))
	return run
}

func isolationCostCharge(run *domain.JobRun) domain.CostCharge {
	return domain.CostCharge{
		Key: "isolation:" + run.ID, OrganizationID: "org-isolation", RunID: run.ID,
		ExecutionMode: "http", AmountMicroUSD: 20, At: time.Now(),
	}
}

func isolationCostEvent(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	run := isolationCostRun(t, ctx, q, owner)
	charge := isolationCostCharge(run)
	recorded, err := q.SettleCost(ctx, owner, charge)
	require.NoError(t, err)
	require.True(t, recorded)
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			use, err := q.SumCostUse(ctx, scope, domain.CostUseQuery{RunID: run.ID}, isolationCostGrace)
			return use.SpentMicroUSD > 0, err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			again := charge
			again.AmountMicroUSD = 999
			_, err := q.SettleCost(ctx, scope, again)
			return err
		},
		where: `idempotency_key = $1`,
		args:  []any{charge.Key},
	}
}

func isolationCostBudget(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	budget, err := q.UpsertCostBudget(ctx, owner, domain.CostBudget{
		Scope: domain.CostBudgetProject, Period: domain.CostPeriodDay, LimitMicroUSD: 100, OnBreach: domain.CostBudgetHold,
	})
	require.NoError(t, err)
	listed := func(ctx context.Context, scope store.ProjectScope) (bool, error) {
		budgets, err := q.ListCostBudgets(ctx, scope)
		return slices.ContainsFunc(budgets, func(b domain.CostBudget) bool { return b.ID == budget.ID }), err
	}
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			set, err := q.CostBudgetsForJob(ctx, scope, "")
			return slices.ContainsFunc(set.Budgets, func(b domain.CostBudget) bool { return b.ID == budget.ID }), err
		},
		list: listed,
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.DeleteCostBudget(ctx, scope, budget.ID), store.ErrCostBudgetNotFound)
		},
		where: `id = $1`,
		args:  []any{budget.ID},
	}
}

func isolationCostReservation(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	run := isolationCostRun(t, ctx, q, owner)
	var generation int64
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT ready_generation FROM runs WHERE id = $1`, run.ID).Scan(&generation))
	reservation := domain.CostReservation{RunID: run.ID, JobID: run.JobID, ClaimGeneration: generation, AmountMicroUSD: 20}
	require.NoError(t, q.ReserveRunCost(ctx, owner, reservation, "isolation:"+run.ID))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			use, err := q.SumCostUse(ctx, scope, domain.CostUseQuery{JobID: run.JobID}, isolationCostGrace)
			return use.ReservedMicroUSD > 0, err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			again := reservation
			again.AmountMicroUSD = 999
			return q.ReserveRunCost(ctx, scope, again, "isolation:"+run.ID)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			charge := isolationCostCharge(run)
			charge.Key = "isolation-other:" + run.ID
			_, err := q.SettleCost(ctx, scope, charge)
			return err
		},
		where: `run_id = $1`,
		args:  []any{run.ID},
	}
}

func isolationCostHold(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	run := isolationCostRun(t, ctx, q, owner)
	hold := domain.CostHold{RunID: run.ID, JobID: run.JobID, BudgetIDs: []string{newID()}, Reason: "isolation"}
	require.NoError(t, q.OpenCostHold(ctx, owner, hold))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetCostHold(ctx, scope, run.ID)
			return isolationSeen(err, store.ErrCostHoldNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			holds, err := q.ListCostHolds(ctx, scope, 10)
			return slices.ContainsFunc(holds, func(h domain.CostHold) bool { return h.RunID == run.ID }), err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			other := hold
			other.Reason = "taken over"
			return q.OpenCostHold(ctx, scope, other)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			closed, err := q.CloseCostHold(ctx, scope, run.ID, "isolation", nil)
			if closed {
				t.Error("another project closed the hold")
			}
			return err
		},
		where: `run_id = $1`,
		args:  []any{run.ID},
	}
}

// The cost analytics reads take a project id rather than a scope value; the harness binds
// the scope's id.
func isolationCostStats(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	hour := time.Now().UTC().Truncate(time.Hour)
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO cost_stats_hourly (project_id, hour, compute_cost_microusd, run_count)
		VALUES ($1, $2, 20, 1)`, owner.ProjectID(), hour)
	require.NoError(t, err)
	return isolationRow{
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			points, err := q.GetCostTrendsScoped(ctx, scope, hour.Add(-48*time.Hour), hour.Add(time.Hour))
			return len(points) > 0, err
		},
		where: `project_id = $1`,
		args:  []any{owner.ProjectID()},
	}
}

func isolationUsageDaily(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	now := time.Now()
	require.NoError(t, q.AddUsageMeter(ctx, owner, domain.UsageMeterRuns, now, 1))
	return isolationRow{
		update: func(ctx context.Context, scope store.ProjectScope) error {
			return q.AddUsageMeter(ctx, scope, domain.UsageMeterRuns, now, 100)
		},
		where: `project_id = $1`,
		args:  []any{owner.ProjectID()},
	}
}

func isolationUsageLease(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	day := domain.UsageDay(time.Now())
	next := day.AddDate(0, 0, 1)
	slice, err := q.GrantUsageLease(ctx, owner, domain.UsageLeaseGrant{
		Meter: domain.UsageMeterRuns, Day: day, TTL: time.Hour,
	})
	require.NoError(t, err)
	spent, err := q.SpendUsageLease(ctx, owner, slice.LeaseID, 1)
	require.NoError(t, err)
	require.True(t, spent)
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			committed, err := q.UsageCommitted(ctx, scope, domain.UsageMeterRuns, []time.Time{day}, []time.Time{next})
			if err != nil {
				return false, err
			}
			return committed[0].Used > 0, nil
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			rows, err := q.ListUsageDaily(ctx, scope, day, next)
			return len(rows) > 0, err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			spent, err := q.SpendUsageLease(ctx, scope, slice.LeaseID, 100)
			if err == nil && spent {
				return errors.New("another project counted on the lease")
			}
			return err
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			_, err := q.RevokeUsageLeases(ctx, scope, domain.UsageMeterRuns, day, next)
			return err
		},
		where: `project_id = $1`,
		args:  []any{owner.ProjectID()},
	}
}

// TestCostReportReadsAreScoped covers the reads a cost report makes: another project
// neither finds the run it would lock nor sees what the run's reports recorded.
func TestCostReportReadsAreScoped(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	owner, other := scopedProject(newID()), scopedProject(newID())
	run := isolationCostRun(t, ctx, q, owner)
	charge := isolationCostCharge(run)
	charge.Key = "run_report:" + run.ID + ":1:20"
	_, err := q.SettleCost(ctx, owner, charge)
	require.NoError(t, err)

	t.Run("DB-023 USE-061 the run is locked only by its project", func(t *testing.T) {
		locked, err := q.LockRunForCost(ctx, owner, run.ID)
		require.NoError(t, err)
		require.Equal(t, run.JobID, locked.JobID)
		_, err = q.LockRunForCost(ctx, other, run.ID)
		require.ErrorIs(t, err, store.ErrRunNotFound)
	})

	t.Run("DB-023 USE-061 reported cost is summed only for its project", func(t *testing.T) {
		prefix := "run_report:" + run.ID + ":1:"
		own, err := q.SumReportedRunCost(ctx, owner, run.ID, prefix)
		require.NoError(t, err)
		require.Equal(t, int64(20), own)
		foreign, err := q.SumReportedRunCost(ctx, other, run.ID, prefix)
		require.NoError(t, err)
		require.Zero(t, foreign)
	})
}

func TestCostBudgetCountersAreScoped(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	owner, other := scopedProject(newID()), scopedProject(newID())
	budget, err := q.UpsertCostBudget(ctx, owner, domain.CostBudget{
		Scope: domain.CostBudgetProject, Period: domain.CostPeriodDay, LimitMicroUSD: 100, OnBreach: domain.CostBudgetBlock,
	})
	require.NoError(t, err)
	today := time.Now().UTC().Truncate(24 * time.Hour)
	windows := []domain.CostBudgetWindow{{Budget: budget, From: today, To: today.AddDate(0, 0, 1)}}
	seeded := func(t *testing.T) bool {
		t.Helper()
		counters, err := q.ReadCostBudgetCounters(ctx, owner, windows)
		require.NoError(t, err)
		_, ok := counters[budget.ID]
		return ok
	}

	t.Run("DB-023 USE-056 another project cannot seed the budget's counter", func(t *testing.T) {
		require.NoError(t, q.SeedCostBudgetCounters(ctx, other, windows))
		require.False(t, seeded(t))
		require.NoError(t, q.SeedCostBudgetCounters(ctx, owner, windows))
		require.True(t, seeded(t))
	})

	t.Run("DB-023 USE-056 another project cannot read or reserve against the counter", func(t *testing.T) {
		counters, err := q.ReadCostBudgetCounters(ctx, other, windows)
		require.NoError(t, err)
		require.Empty(t, counters)

		run := isolationCostRun(t, ctx, q, other)
		check, err := q.ReserveCostBudgets(ctx, other, domain.CostAdmission{
			Reservation: domain.CostReservation{RunID: run.ID, JobID: run.JobID, ClaimGeneration: 1, AmountMicroUSD: 30},
			ChargeKey:   "isolation:" + run.ID, Budgets: windows,
		})
		require.NoError(t, err)
		require.Empty(t, check.Budgets, "the foreign budget is not checked and its use is not told")

		counters, err = q.ReadCostBudgetCounters(ctx, owner, windows)
		require.NoError(t, err)
		require.Equal(t, domain.CostUse{}, counters[budget.ID])
	})
}
