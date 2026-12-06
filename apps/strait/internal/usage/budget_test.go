package usage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestBudgetChecker(t *testing.T, store *fakeCostStore) *BudgetChecker {
	t.Helper()
	b := NewBudgetChecker(store, nil)
	require.NotNil(t, b)
	b.now = func() time.Time { return time.Date(2026, time.December, 17, 9, 30, 0, 0, time.UTC) }
	return b
}

func TestBudgetChecker_CheckProjectBudgetLimit(t *testing.T) {
	ctx := context.Background()

	t.Run("USE-055 a project with no budget is allowed and spend is never read", func(t *testing.T) {
		store := newFakeCostStore()
		store.budget = -1
		store.action = BudgetActionBlock
		b := newTestBudgetChecker(t, store)

		require.NoError(t, b.CheckProjectBudgetLimit(ctx, "proj-1"))
		assert.Zero(t, store.spendCalls)
	})

	t.Run("USE-056 a block budget allows spend one microusd under and refuses at and over the budget", func(t *testing.T) {
		store := newFakeCostStore()
		store.budget = 1000
		store.action = BudgetActionBlock
		b := newTestBudgetChecker(t, store)

		store.spend = 999
		require.NoError(t, b.CheckProjectBudgetLimit(ctx, "proj-1"))

		for _, spend := range []int64{1000, 1001} {
			store.spend = spend
			err := b.CheckProjectBudgetLimit(ctx, "proj-1")

			require.ErrorIs(t, err, ErrBudgetExhausted)
			var be *BudgetError
			require.ErrorAs(t, err, &be)
			assert.Equal(t, "budget_exhausted", be.Code())
			assert.Contains(t, err.Error(), ReasonProjectBudgetReached)
		}
	})

	t.Run("USE-056 a reject budget refuses like a block budget", func(t *testing.T) {
		store := newFakeCostStore()
		store.budget = 1000
		store.action = BudgetActionReject
		store.spend = 1000
		b := newTestBudgetChecker(t, store)

		require.ErrorIs(t, b.CheckProjectBudgetLimit(ctx, "proj-1"), ErrBudgetExhausted)
	})

	t.Run("USE-057 a block budget of zero refuses any spend and allows none", func(t *testing.T) {
		store := newFakeCostStore()
		store.budget = 0
		store.action = BudgetActionBlock
		b := newTestBudgetChecker(t, store)

		store.spend = 0
		require.NoError(t, b.CheckProjectBudgetLimit(ctx, "proj-1"))

		store.spend = 1
		require.ErrorIs(t, b.CheckProjectBudgetLimit(ctx, "proj-1"), ErrBudgetExhausted)
	})

	t.Run("USE-058 a notify budget allows the run at and over the budget", func(t *testing.T) {
		store := newFakeCostStore()
		store.budget = 1000
		store.action = BudgetActionNotify
		b := newTestBudgetChecker(t, store)

		for _, spend := range []int64{1000, 5000} {
			store.spend = spend
			require.NoError(t, b.CheckProjectBudgetLimit(ctx, "proj-1"))
		}
		assert.Zero(t, store.spendCalls, "with no threshold notifier a notify budget needs no spend read")
	})

	t.Run("USE-063 the spend window opens on the first instant of the current UTC month", func(t *testing.T) {
		store := newFakeCostStore()
		store.budget = 1000
		store.action = BudgetActionBlock
		b := newTestBudgetChecker(t, store)

		require.NoError(t, b.CheckProjectBudgetLimit(ctx, "proj-1"))

		assert.Equal(t, time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC), store.spendFrom)
	})

	t.Run("USE-063 a new month starts from a window with no carried spend", func(t *testing.T) {
		store := newFakeCostStore()
		store.budget = 1000
		store.action = BudgetActionBlock
		b := newTestBudgetChecker(t, store)
		b.now = func() time.Time { return time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC) }

		require.NoError(t, b.CheckProjectBudgetLimit(ctx, "proj-1"))

		assert.Equal(t, time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC), store.spendFrom)
	})

	t.Run("USE-066 a budget read failure fails closed with a degraded error", func(t *testing.T) {
		boom := errors.New("budget read failed")
		store := newFakeCostStore()
		store.budgetErr = boom
		b := newTestBudgetChecker(t, store)

		err := b.CheckProjectBudgetLimit(ctx, "proj-1")

		require.ErrorIs(t, err, ErrServiceDegraded)
		require.ErrorIs(t, err, boom)
	})

	t.Run("USE-066 a spend read failure fails closed for a blocking budget", func(t *testing.T) {
		boom := errors.New("spend read failed")
		store := newFakeCostStore()
		store.budget = 1000
		store.action = BudgetActionBlock
		store.spendErr = boom
		b := newTestBudgetChecker(t, store)

		err := b.CheckProjectBudgetLimit(ctx, "proj-1")

		require.ErrorIs(t, err, ErrServiceDegraded)
		require.ErrorIs(t, err, boom)
	})

	t.Run("USE-066 a spend read failure does not block a notify budget", func(t *testing.T) {
		store := newFakeCostStore()
		store.budget = 1000
		store.action = BudgetActionNotify
		store.spendErr = errors.New("spend read failed")
		b := newTestBudgetChecker(t, store)
		b.WithThresholds(NewThresholdNotifier(nil, nil, nil))

		require.NoError(t, b.CheckProjectBudgetLimit(ctx, "proj-1"))
	})

	t.Run("a nil checker and an empty project id allow the run", func(t *testing.T) {
		var nilChecker *BudgetChecker
		require.NoError(t, nilChecker.CheckProjectBudgetLimit(ctx, "proj-1"))

		store := newFakeCostStore()
		b := newTestBudgetChecker(t, store)
		require.NoError(t, b.CheckProjectBudgetLimit(ctx, ""))
		assert.Zero(t, store.spendCalls)
	})

	t.Run("a nil store yields a nil checker", func(t *testing.T) {
		assert.Nil(t, NewBudgetChecker(nil, nil))
	})
}

func TestBudgetReached(t *testing.T) {
	t.Run("USE-056 the boundary is spend greater than or equal to the budget", func(t *testing.T) {
		assert.False(t, budgetReached(100, 99))
		assert.True(t, budgetReached(100, 100))
		assert.True(t, budgetReached(100, 101))
	})

	t.Run("USE-057 a zero budget is reached by any spend only", func(t *testing.T) {
		assert.False(t, budgetReached(0, 0))
		assert.True(t, budgetReached(0, 1))
	})

	t.Run("USE-055 a negative budget is never reached", func(t *testing.T) {
		assert.False(t, budgetReached(-1, 1_000_000))
	})
}

func TestValidBudgetAction(t *testing.T) {
	t.Run("USE-060 only block, reject, and notify are valid actions", func(t *testing.T) {
		for _, a := range []string{BudgetActionBlock, BudgetActionReject, BudgetActionNotify} {
			assert.True(t, ValidBudgetAction(a), a)
		}
		for _, a := range []string{"", "warn", "hold", "BLOCK", "drop table"} {
			assert.False(t, ValidBudgetAction(a), a)
		}
	})
}

func TestCostService_SetProjectBudget(t *testing.T) {
	ctx := context.Background()

	t.Run("USE-060 an unknown action is rejected with a typed error and stores nothing", func(t *testing.T) {
		store := newFakeCostStore()
		svc := NewCostService(store, store)

		err := svc.SetProjectBudget(ctx, "proj-1", 50_000_000, "invalid")

		require.ErrorIs(t, err, ErrBudgetInvalid)
		assert.False(t, store.setBudgetOK)
	})

	t.Run("USE-060 a negative budget is stored as no budget", func(t *testing.T) {
		store := newFakeCostStore()
		svc := NewCostService(store, store)

		require.NoError(t, svc.SetProjectBudget(ctx, "proj-1", -5, BudgetActionNotify))

		assert.Equal(t, int64(-1), store.setBudget)
	})

	t.Run("USE-056 a valid budget and action are stored", func(t *testing.T) {
		store := newFakeCostStore()
		svc := NewCostService(store, store)

		require.NoError(t, svc.SetProjectBudget(ctx, "proj-1", 50_000_000, BudgetActionReject))

		assert.Equal(t, int64(50_000_000), store.setBudget)
		assert.Equal(t, BudgetActionReject, store.setAction)
	})
}

func TestCostService_GetProjectBudget(t *testing.T) {
	ctx := context.Background()

	t.Run("the response reports spend and percent used", func(t *testing.T) {
		store := newFakeCostStore()
		store.budget, store.action, store.spend = 2000, BudgetActionBlock, 500
		svc := NewCostService(store, store)

		got, err := svc.GetProjectBudget(ctx, "proj-1")

		require.NoError(t, err)
		assert.Equal(t, &ProjectBudgetResponse{
			ProjectID: "proj-1", MonthlyBudgetMicro: 2000, BudgetAction: BudgetActionBlock,
			CurrentSpendMicro: 500, PercentUsed: 25,
		}, got)
	})

	t.Run("no budget reports zero percent", func(t *testing.T) {
		store := newFakeCostStore()
		store.spend = 500
		svc := NewCostService(store, store)

		got, err := svc.GetProjectBudget(ctx, "proj-1")

		require.NoError(t, err)
		assert.Zero(t, got.PercentUsed)
	})

	t.Run("a read failure is returned wrapped", func(t *testing.T) {
		boom := errors.New("boom")
		store := newFakeCostStore()
		store.budgetErr = boom
		svc := NewCostService(store, store)

		_, err := svc.GetProjectBudget(ctx, "proj-1")

		require.ErrorIs(t, err, boom)
	})
}
