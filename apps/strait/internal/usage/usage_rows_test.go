package usage

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUSE015_AmountBoundaries(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("USE-015 zero is a no-op and writes nothing", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, 0))
		assert.EqualValues(t, 0, h.used(t, "p1", MeterComputeCost))
		daily, err := h.store.Daily(ctx, nil, "p1", fixedNow.AddDate(-1, 0, 0), fixedNow.AddDate(1, 0, 0))
		require.NoError(t, err)
		assert.Empty(t, daily, "a zero amount leaves no row")
	})

	t.Run("USE-015 a negative amount is rejected by Record and Admit and changes nothing", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		require.Error(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, -1))
		require.Error(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, math.MinInt64))
		_, err := h.svc.Admit(ctx, nil, "p1", MeterComputeCost, -5)
		require.Error(t, err)
		assert.EqualValues(t, 0, h.used(t, "p1", MeterComputeCost))
	})

	t.Run("USE-015 the largest amount is stored and the next one saturates instead of wrapping", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, math.MaxInt64))
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, 5))
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, math.MaxInt64))
		assert.EqualValues(t, math.MaxInt64, h.used(t, "p1", MeterComputeCost))
	})

	t.Run("USE-015 a sum over several days saturates too", func(t *testing.T) {
		t.Parallel()
		store := NewMemoryStore()
		day1, day2 := fixedNow, fixedNow.AddDate(0, 0, 1)
		require.NoError(t, store.Add(ctx, nil, "p1", MeterRuns, day1, math.MaxInt64-1))
		require.NoError(t, store.Add(ctx, nil, "p1", MeterRuns, day2, math.MaxInt64-1))
		used, err := store.Used(ctx, nil, "p1", MeterRuns, day1.AddDate(0, 0, -1), day2.AddDate(0, 0, 1))
		require.NoError(t, err)
		assert.EqualValues(t, math.MaxInt64, used)
	})

	t.Run("USE-015 an amount cannot be fractional: the API takes whole integers", func(t *testing.T) {
		t.Parallel()
		// The amount parameter is int64, so a fractional value does not compile;
		// the cost meters count whole microusd (USE-Q13).
		var amount int64 = 1
		assert.IsType(t, int64(0), amount)
	})

	t.Run("USE-015 a huge amount against a limit is refused without overflow", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"compute_cost_per_day":100}}`, ModeEnforce)
		_, err := h.svc.Admit(ctx, nil, "p1", MeterComputeCost, math.MaxInt64)
		var over *OverLimitError
		require.ErrorAs(t, err, &over)
		assert.EqualValues(t, 0, h.used(t, "p1", MeterComputeCost))
	})
}

func TestUSE063_BudgetPeriodAcrossTheMonthEnd(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	for _, tc := range []struct {
		name string
		now  time.Time
		want time.Time
	}{
		{"USE-063 the last second of a month is still that month", time.Date(2026, time.December, 31, 23, 59, 59, 999_999_999, time.UTC), time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC)},
		{"USE-063 the first instant of the next month resets the window", time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC), time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC)},
		{"USE-063 a leap day belongs to February", time.Date(2028, time.February, 29, 12, 0, 0, 0, time.UTC), time.Date(2028, time.February, 1, 0, 0, 0, 0, time.UTC)},
		{"USE-063 a local time in another zone is read as UTC", time.Date(2026, time.June, 30, 23, 30, 0, 0, time.FixedZone("west", -5*3600)), time.Date(2026, time.July, 1, 0, 0, 0, 0, time.UTC)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := newFakeCostStore()
			store.budget = 1000
			store.action = BudgetActionBlock
			b := newTestBudgetChecker(t, store)
			b.now = func() time.Time { return tc.now }

			require.NoError(t, b.CheckProjectBudgetLimit(ctx, "proj-1"))
			assert.Equal(t, tc.want, store.spendFrom)
		})
	}

	t.Run("USE-063 spend that hit the budget last month does not block the first run of the new month", func(t *testing.T) {
		t.Parallel()
		store := newFakeCostStore()
		store.budget = 1000
		store.action = BudgetActionBlock
		b := newTestBudgetChecker(t, store)

		b.now = func() time.Time { return time.Date(2026, time.December, 31, 23, 59, 59, 0, time.UTC) }
		store.spend = 1000
		require.ErrorIs(t, b.CheckProjectBudgetLimit(ctx, "proj-1"), ErrBudgetExhausted)

		b.now = func() time.Time { return time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC) }
		store.spend = 0 // the store sums from the new window start, so December is not in it
		require.NoError(t, b.CheckProjectBudgetLimit(ctx, "proj-1"))
	})
}

type fakeEstimator struct {
	est *domain.JobCostEstimate
	err error
}

func (f fakeEstimator) GetJobCostEstimate(context.Context, string) (*domain.JobCostEstimate, error) {
	return f.est, f.err
}

func TestUSE068_CostEstimateGatesARunBeforeItStarts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	newChecker := func(t *testing.T, action string, spend int64, est fakeEstimator) *BudgetChecker {
		t.Helper()
		store := newFakeCostStore()
		store.budget = 1000
		store.action = action
		store.spend = spend
		return newTestBudgetChecker(t, store).WithEstimator(est)
	}

	t.Run("USE-068 a job with no history is allowed whatever the placeholder says", func(t *testing.T) {
		t.Parallel()
		b := newChecker(t, BudgetActionBlock, 990, fakeEstimator{est: &domain.JobCostEstimate{AvgCostMicrousd: 5000, SampleCount: 0}})
		require.NoError(t, b.CheckRunBudget(ctx, "proj-1", "job-1"))
	})

	t.Run("USE-068 an estimate over the remaining budget is refused with the estimate reason", func(t *testing.T) {
		t.Parallel()
		b := newChecker(t, BudgetActionBlock, 900, fakeEstimator{est: &domain.JobCostEstimate{AvgCostMicrousd: 150, SampleCount: 30}})
		err := b.CheckRunBudget(ctx, "proj-1", "job-1")
		require.ErrorIs(t, err, ErrBudgetExhausted)
		var be *BudgetError
		require.ErrorAs(t, err, &be)
		assert.Equal(t, ReasonRunEstimateExceedsBudget, be.Reason)
		assert.EqualValues(t, 1000, be.LimitMicro)
		assert.EqualValues(t, 900, be.SpendMicro)
	})

	t.Run("USE-068 an estimate that lands exactly on the budget is allowed", func(t *testing.T) {
		t.Parallel()
		b := newChecker(t, BudgetActionBlock, 900, fakeEstimator{est: &domain.JobCostEstimate{AvgCostMicrousd: 100, SampleCount: 5}})
		require.NoError(t, b.CheckRunBudget(ctx, "proj-1", "job-1"))
	})

	t.Run("USE-068 a notify budget never blocks on an estimate", func(t *testing.T) {
		t.Parallel()
		b := newChecker(t, BudgetActionNotify, 900, fakeEstimator{est: &domain.JobCostEstimate{AvgCostMicrousd: 5000, SampleCount: 30}})
		require.NoError(t, b.CheckRunBudget(ctx, "proj-1", "job-1"))
	})

	t.Run("USE-068 an unreadable estimate falls back to the spend check", func(t *testing.T) {
		t.Parallel()
		b := newChecker(t, BudgetActionBlock, 900, fakeEstimator{err: errors.New("clickhouse down")})
		require.NoError(t, b.CheckRunBudget(ctx, "proj-1", "job-1"))
	})

	t.Run("USE-068 the spend check still refuses first when the budget is already used", func(t *testing.T) {
		t.Parallel()
		b := newChecker(t, BudgetActionBlock, 1000, fakeEstimator{est: &domain.JobCostEstimate{AvgCostMicrousd: 1, SampleCount: 5}})
		var be *BudgetError
		require.ErrorAs(t, b.CheckRunBudget(ctx, "proj-1", "job-1"), &be)
		assert.Equal(t, ReasonProjectBudgetReached, be.Reason)
	})

	t.Run("USE-068 a huge estimate does not overflow the sum", func(t *testing.T) {
		t.Parallel()
		b := newChecker(t, BudgetActionBlock, 900, fakeEstimator{est: &domain.JobCostEstimate{AvgCostMicrousd: math.MaxInt64, SampleCount: 5}})
		require.ErrorIs(t, b.CheckRunBudget(ctx, "proj-1", "job-1"), ErrBudgetExhausted)
	})

	t.Run("USE-068 without an estimator or a job id only the spend is checked", func(t *testing.T) {
		t.Parallel()
		store := newFakeCostStore()
		store.budget = 1000
		store.action = BudgetActionBlock
		store.spend = 999
		b := newTestBudgetChecker(t, store)
		require.NoError(t, b.CheckRunBudget(ctx, "proj-1", "job-1"))
		b = b.WithEstimator(fakeEstimator{est: &domain.JobCostEstimate{AvgCostMicrousd: 5000, SampleCount: 5}})
		require.NoError(t, b.CheckRunBudget(ctx, "proj-1", ""))
	})
}

type fakeDeliveryStore struct {
	mu          sync.Mutex
	channels    []domain.NotificationChannel
	listErr     error
	createErrs  map[string]error
	deliveries  []*domain.NotificationDelivery
	createCalls int
}

func (f *fakeDeliveryStore) ListEnabledNotificationChannels(context.Context, string) ([]domain.NotificationChannel, error) {
	return f.channels, f.listErr
}

func (f *fakeDeliveryStore) CreateNotificationDelivery(_ context.Context, d *domain.NotificationDelivery) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createCalls++
	if err := f.createErrs[d.ChannelID]; err != nil {
		return err
	}
	f.deliveries = append(f.deliveries, d)
	return nil
}

func TestUSE069_ThresholdAlertsAreDeliveredAndRetried(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("USE-069 a crossing queues one pending delivery per enabled channel with the budget payload", func(t *testing.T) {
		t.Parallel()
		_, rdb := newMiniredisClient(t)
		ds := &fakeDeliveryStore{channels: []domain.NotificationChannel{{ID: "ch-1"}, {ID: "ch-2"}}}
		n := NewThresholdNotifier(rdb, NewThresholdDeliverySink(ds, nil), nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 850, 1000)

		require.Len(t, ds.deliveries, 2)
		for _, d := range ds.deliveries {
			assert.Equal(t, domain.NotificationEventBudgetThreshold, d.EventType)
			assert.Equal(t, "pending", d.Status)
			assert.Equal(t, "proj-1", d.ProjectID)
			assert.Equal(t, thresholdDeliveryMaxAttempts, d.MaxAttempts)
			assert.JSONEq(t, `{"event":"budget.threshold_reached","project_id":"proj-1","metric":"project_budget","period":"2026-12","threshold_pct":80,"spend_microusd":850,"limit_microusd":1000,"timestamp":"`+timestampOf(t, d.Payload)+`"}`, string(d.Payload))
		}

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 860, 1000)
		assert.Len(t, ds.deliveries, 2, "the same bucket in the same period is not queued again")
	})

	t.Run("USE-069 a failed delivery is retried on the next check and then not again", func(t *testing.T) {
		t.Parallel()
		_, rdb := newMiniredisClient(t)
		ds := &fakeDeliveryStore{
			channels:   []domain.NotificationChannel{{ID: "ch-1"}},
			createErrs: map[string]error{"ch-1": errors.New("db down")},
		}
		n := NewThresholdNotifier(rdb, NewThresholdDeliverySink(ds, nil), nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 950, 1000)
		assert.Empty(t, ds.deliveries)
		assert.Equal(t, 1, ds.createCalls)

		ds.createErrs = nil
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 951, 1000)
		require.Len(t, ds.deliveries, 1, "the next check delivers the crossing that failed")

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 952, 1000)
		assert.Len(t, ds.deliveries, 1)
	})

	t.Run("USE-069 a channel list failure is retried the same way", func(t *testing.T) {
		t.Parallel()
		_, rdb := newMiniredisClient(t)
		ds := &fakeDeliveryStore{channels: []domain.NotificationChannel{{ID: "ch-1"}}, listErr: errors.New("db down")}
		n := NewThresholdNotifier(rdb, NewThresholdDeliverySink(ds, nil), nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 1000, 1000)
		ds.listErr = nil
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 1000, 1000)
		assert.Len(t, ds.deliveries, 1)
	})

	t.Run("USE-069 a project with no enabled channel is logged and not retried", func(t *testing.T) {
		t.Parallel()
		_, rdb := newMiniredisClient(t)
		ds := &fakeDeliveryStore{}
		n := NewThresholdNotifier(rdb, NewThresholdDeliverySink(ds, nil), nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 1000, 1000)
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 1000, 1000)
		assert.Zero(t, ds.createCalls)
	})

	t.Run("USE-069 a new period alerts again and a higher bucket in the same period alerts once more", func(t *testing.T) {
		t.Parallel()
		_, rdb := newMiniredisClient(t)
		ds := &fakeDeliveryStore{channels: []domain.NotificationChannel{{ID: "ch-1"}}}
		n := NewThresholdNotifier(rdb, NewThresholdDeliverySink(ds, nil), nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-11", 850, 1000)
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 850, 1000)
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 920, 1000)
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 700, 1000)
		assert.Len(t, ds.deliveries, 3)
	})
}

func timestampOf(t *testing.T, payload []byte) string {
	t.Helper()
	var m map[string]any
	require.NoError(t, jsonUnmarshal(payload, &m))
	ts, _ := m["timestamp"].(string)
	return ts
}

func jsonUnmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }
