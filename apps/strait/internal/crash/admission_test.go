//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/store"
)

// budgetBooks is a budget's counter beside the rows it counts.
type budgetBooks struct {
	Spent        int64
	Reserved     int64
	Ledger       int64
	Reservations int64
}

func readBudgetBooks(ctx context.Context, t require.TestingT, s *Stack, budgetID string) budgetBooks {
	var b budgetBooks
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT c.spent_microusd + COALESCE((SELECT SUM(spent_microusd) FROM cost_budget_counter_shards WHERE budget_id = c.budget_id), 0)::bigint,
			c.reserved_microusd + COALESCE((SELECT SUM(reserved_microusd) FROM cost_budget_counter_shards WHERE budget_id = c.budget_id), 0)::bigint,
			(SELECT COALESCE(SUM(compute_cost_microusd), 0) FROM billing_cost_events WHERE project_id = $2),
			(SELECT COALESCE(SUM(amount_microusd), 0) FROM cost_reservations WHERE project_id = $2)
		FROM cost_budget_counters c WHERE c.budget_id = $1`, budgetID, s.ProjectID()).
		Scan(&b.Spent, &b.Reserved, &b.Ledger, &b.Reservations))
	return b
}

// TestBudgetCountersKilledBetweenReserveAndSettle kills the worker that holds a run's
// reservation, at each point before its cost is written. The counter must keep matching
// the ledger and the reservations, the run is charged at most once, and a reservation
// nothing will settle does not hold the budget for good.
func TestBudgetCountersKilledBetweenReserveAndSettle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()

	s := Start(t, Config{Processes: jobKillProcesses(nil), Endpoint: EndpointConfig{Dedupe: true}})
	owner, survivor := s.Process("worker-1"), s.Process("worker-2")
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "budgeted"})
	require.NoError(t, err)
	scope, err := store.NewProjectScope(s.ProjectID())
	require.NoError(t, err)
	budget, err := store.New(s.DB).UpsertCostBudget(ctx, scope, domain.CostBudget{
		Scope: domain.CostBudgetProject, Period: domain.CostPeriodDay, LimitMicroUSD: 1_000_000, OnBreach: domain.CostBudgetBlock,
	})
	require.NoError(t, err)

	runKilledAt := func(t *testing.T, jobID, key string, point crashpoint.Point) (string, domain.RunStateName) {
		t.Helper()
		require.NoError(t, survivor.Pause())
		owner.SetEnv(crashpoint.EnvVar, string(point))
		require.NoError(t, owner.Restart(ctx))
		owner.UnsetEnv(crashpoint.EnvVar)
		runID, err := s.TriggerRun(ctx, jobID, key)
		require.NoError(t, err)
		wctx, wcancel := context.WithTimeout(ctx, time.Minute)
		defer wcancel()
		require.NoError(t, waitExit(wctx, owner))
		require.True(t, owner.SelfKilled(), "worker-1 exited without its kill point")
		require.NoError(t, survivor.Resume())
		status, err := s.WaitRunStatus(ctx, runID, isTerminal)
		require.NoError(t, err)
		return runID, status
	}
	charges := func(t require.TestingT, runID string) (n int) {
		require.NoError(t, s.DB.QueryRow(ctx,
			`SELECT count(*) FROM billing_cost_events WHERE project_id = $1 AND run_id = $2`, s.ProjectID(), runID).Scan(&n))
		return n
	}
	settledOnce := func(t *testing.T, runID string) {
		t.Helper()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Equal(c, 1, charges(c, runID))
			books := readBudgetBooks(ctx, c, s, budget.ID)
			assert.Zero(c, books.Reservations)
			assert.Equal(c, budgetBooks{Spent: books.Ledger, Ledger: books.Ledger}, books)
		}, 30*time.Second, 200*time.Millisecond)
	}

	for _, tc := range []struct {
		name  string
		point crashpoint.Point
	}{
		{name: "USE-056 a worker killed after reserving and before the call is charged once", point: crashpoint.WorkerBeforeDispatch},
		{name: "USE-056 a worker killed after the call and before the result is charged once", point: crashpoint.WorkerAfterDispatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runID, status := runKilledAt(t, jobID, string(tc.point), tc.point)
			require.Equal(t, domain.RunStateCompleted, status)
			settledOnce(t, runID)
		})
	}

	t.Run("USE-056 a reservation nothing will settle stays counted until it expires", func(t *testing.T) {
		// With no retry the run ends with its worker, so no result and no cost follow.
		onceID, err := s.CreateJob(ctx, JobSpec{Name: "budgeted-once", MaxAttempts: 1})
		require.NoError(t, err)
		runID, status := runKilledAt(t, onceID, "never-settled", crashpoint.WorkerBeforeDispatch)
		require.NotEqual(t, domain.RunStateCompleted, status)

		assert.Zero(t, charges(t, runID))
		books := readBudgetBooks(ctx, t, s, budget.ID)
		assert.Positive(t, books.Reservations, "the dead worker's reservation is still there")
		assert.Equal(t, books.Ledger, books.Spent)
		assert.Equal(t, books.Reservations, books.Reserved)

		// The grace after a run ends is a minute, and the sweep runs every 15 seconds.
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			books := readBudgetBooks(ctx, c, s, budget.ID)
			assert.Zero(c, books.Reservations)
			assert.Zero(c, books.Reserved)
			assert.Equal(c, books.Ledger, books.Spent)
		}, 2*time.Minute, time.Second)
	})
}

// TestUsageLeaseKilledBetweenCountAndFlush kills the API while runs it admitted are
// counted only on its lease. Nothing is lost, the limit is still reached exactly, and the
// dead lease is taken back.
func TestUsageLeaseKilledBetweenCountAndFlush(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()

	const limit = 400
	s := Start(t, Config{
		Processes: jobKillProcesses(nil),
		Env:       map[string]string{"USAGE_LIMITS": `{"default":{"runs_per_day":` + strconv.Itoa(limit) + `}}`},
	})
	api := s.Process("api")
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "metered"})
	require.NoError(t, err)

	scalar := func(t require.TestingT, sql string) (n int64) {
		require.NoError(t, s.DB.QueryRow(ctx, sql, s.ProjectID()).Scan(&n))
		return n
	}
	const (
		runs      = `SELECT count(*) FROM runs WHERE project_id = $1`
		daily     = `SELECT COALESCE(SUM(amount), 0)::bigint FROM usage_daily WHERE project_id = $1 AND meter = 'runs'`
		unflushed = `SELECT COALESCE(SUM(s.consumed), 0)::bigint FROM usage_lease_shards s
			JOIN usage_leases l ON l.id = s.lease_id WHERE l.project_id = $1`
		committed = `SELECT (` + daily + `) + (` + unflushed + `)`
	)

	// held is what leases still grant and have not counted.
	const held = `SELECT COALESCE(SUM(l.granted - (SELECT COALESCE(SUM(s.consumed), 0)
		FROM usage_lease_shards s WHERE s.lease_id = l.id)), 0)::bigint
		FROM usage_leases l WHERE l.project_id = $1`

	sent := 0
	trigger := func(t *testing.T) TriggerResult {
		t.Helper()
		sent++
		for {
			result, err := s.TriggerOnce(ctx, jobID, "metered-"+strconv.Itoa(sent))
			require.NoError(t, err)
			// A busy connection pool also answers 429. That says nothing of the limit, and
			// the same key is sent again as a client does.
			if !strings.Contains(result.Refusal, "database admission control throttled") {
				return result
			}
			require.NoError(t, sleepCtx(ctx, 100*time.Millisecond))
		}
	}
	// killHoldingLease triggers until the API can be killed while it holds room it
	// has not used and counts it has not flushed.
	killHoldingLease := func(t *testing.T) {
		t.Helper()
		for range 8 {
			for range 20 {
				status := trigger(t).Status
				require.Equal(t, http.StatusCreated, status, "api log:\n%s", strings.Join(api.LogTail(), "\n"))
			}
			require.NoError(t, api.Pause())
			if scalar(t, unflushed) > 0 && scalar(t, held) > 0 {
				require.NoError(t, api.Kill())
				return
			}
			require.NoError(t, api.Resume())
		}
		require.Fail(t, "the API never held an unused and unflushed lease")
	}

	t.Run("USE-017 a count a dead node had not flushed is still counted", func(t *testing.T) {
		killHoldingLease(t)
		assert.Equal(t, scalar(t, runs), scalar(t, committed))
	})

	t.Run("USE-017 a dead node's lease expires and usage_daily catches up", func(t *testing.T) {
		// The API stays dead, so a worker has to take the lease back.
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Zero(c, scalar(c, `SELECT count(*) FROM usage_leases WHERE project_id = $1`))
			assert.Equal(c, scalar(c, runs), scalar(c, daily))
		}, 90*time.Second, time.Second)
	})

	t.Run("USE-029 USE-030 USE-036 the limit is reached exactly while a dead node's lease holds room", func(t *testing.T) {
		require.NoError(t, api.Restart(ctx))
		killHoldingLease(t)
		require.NoError(t, api.Restart(ctx))

		deadline := time.Now().Add(3 * time.Minute)
		for refused := 0; refused < 5; {
			require.True(t, time.Now().Before(deadline), "the limit was not reached")
			result := trigger(t)
			if result.Status == http.StatusCreated {
				continue
			}
			require.Equal(t, http.StatusTooManyRequests, result.Status)
			require.EqualValues(t, limit, scalar(t, runs), "refused before the limit: %s", result.Refusal)
			refused++
		}
		assert.EqualValues(t, limit, scalar(t, committed))
	})
}
