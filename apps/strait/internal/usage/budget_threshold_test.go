package usage

import (
	"context"
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type thresholdSink struct {
	mu     sync.Mutex
	events []ThresholdEvent
}

func (s *thresholdSink) record(_ context.Context, e ThresholdEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, e)
	return nil
}

func (s *thresholdSink) percents() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]int, 0, len(s.events))
	for _, e := range s.events {
		out = append(out, e.Percent)
	}
	return out
}

func TestThresholdNotifier_Emit(t *testing.T) {
	ctx := context.Background()

	t.Run("USE-069 nothing is reported below 80 percent", func(t *testing.T) {
		_, rdb := newMiniredisClient(t)
		sink := &thresholdSink{}
		n := NewThresholdNotifier(rdb, sink.record, nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 79, 100)

		assert.Empty(t, sink.percents())
	})

	t.Run("USE-069 each of 80, 90, and 100 percent is reported once per period", func(t *testing.T) {
		_, rdb := newMiniredisClient(t)
		sink := &thresholdSink{}
		n := NewThresholdNotifier(rdb, sink.record, nil)

		for _, current := range []int64{80, 80, 85, 90, 95, 100, 100, 150} {
			n.Emit(ctx, "proj-1", "project_budget", "2026-12", current, 100)
		}

		assert.Equal(t, []int{80, 90, 100}, sink.percents())
	})

	t.Run("USE-069 a jump past several buckets reports only the highest", func(t *testing.T) {
		_, rdb := newMiniredisClient(t)
		sink := &thresholdSink{}
		n := NewThresholdNotifier(rdb, sink.record, nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 100, 100)

		assert.Equal(t, []int{100}, sink.percents())
		require.Len(t, sink.events, 1)
		assert.Equal(t, ThresholdEvent{
			ProjectID: "proj-1", Metric: "project_budget", Period: "2026-12", Percent: 100, Current: 100, Limit: 100,
		}, sink.events[0])
	})

	t.Run("USE-069 a new period alerts again", func(t *testing.T) {
		_, rdb := newMiniredisClient(t)
		sink := &thresholdSink{}
		n := NewThresholdNotifier(rdb, sink.record, nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 90, 100)
		n.Emit(ctx, "proj-1", "project_budget", "2027-01", 90, 100)

		assert.Equal(t, []int{90, 90}, sink.percents())
	})

	t.Run("USE-069 projects are deduplicated independently", func(t *testing.T) {
		_, rdb := newMiniredisClient(t)
		sink := &thresholdSink{}
		n := NewThresholdNotifier(rdb, sink.record, nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 90, 100)
		n.Emit(ctx, "proj-2", "project_budget", "2026-12", 90, 100)

		assert.Equal(t, []int{90, 90}, sink.percents())
	})

	t.Run("USE-069 a limit of zero or below, or an empty scope, reports nothing", func(t *testing.T) {
		_, rdb := newMiniredisClient(t)
		sink := &thresholdSink{}
		n := NewThresholdNotifier(rdb, sink.record, nil)

		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 10, 0)
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 10, -5)
		n.Emit(ctx, "", "project_budget", "2026-12", 100, 100)
		n.Emit(ctx, "proj-1", "", "2026-12", 100, 100)
		n.Emit(ctx, "proj-1", "project_budget", "", 100, 100)

		assert.Empty(t, sink.percents())
	})

	t.Run("USE-070 a dedup store failure is logged and no report is sent", func(t *testing.T) {
		mr, rdb := newMiniredisClient(t)
		mr.Close()
		sink := &thresholdSink{}
		n := NewThresholdNotifier(rdb, sink.record, nil)

		assert.NotPanics(t, func() {
			n.Emit(ctx, "proj-1", "project_budget", "2026-12", 100, 100)
		})
		assert.Empty(t, sink.percents())
	})

	t.Run("USE-070 a recovered dedup store reports the crossing it missed", func(t *testing.T) {
		mr, rdb := newMiniredisClient(t)
		sink := &thresholdSink{}
		n := NewThresholdNotifier(rdb, sink.record, nil)

		mr.SetError("READONLY")
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 100, 100)
		mr.SetError("")
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 100, 100)

		assert.Equal(t, []int{100}, sink.percents())
	})

	t.Run("without redis the notifier reports nothing, and a nil notifier is safe", func(t *testing.T) {
		sink := &thresholdSink{}
		n := NewThresholdNotifier(nil, sink.record, nil)
		n.Emit(ctx, "proj-1", "project_budget", "2026-12", 100, 100)
		assert.Empty(t, sink.percents())

		var nilNotifier *ThresholdNotifier
		assert.NotPanics(t, func() { nilNotifier.Emit(ctx, "proj-1", "m", "2026-12", 100, 100) })
	})

	t.Run("a nil sink still records the crossing without panicking", func(t *testing.T) {
		_, rdb := newMiniredisClient(t)
		n := NewThresholdNotifier(rdb, nil, nil)

		assert.NotPanics(t, func() { n.Emit(ctx, "proj-1", "project_budget", "2026-12", 100, 100) })
	})
}

func TestBudgetChecker_ReportsThresholds(t *testing.T) {
	ctx := context.Background()

	t.Run("USE-058 a notify budget reports crossings through the sink and still allows the run", func(t *testing.T) {
		_, rdb := newMiniredisClient(t)
		sink := &thresholdSink{}
		store := newFakeCostStore()
		store.budget, store.action, store.spend = 1000, BudgetActionNotify, 1200
		b := newTestBudgetChecker(t, store).WithThresholds(NewThresholdNotifier(rdb, sink.record, nil))

		require.NoError(t, b.CheckProjectBudgetLimit(ctx, "proj-1"))
		require.NoError(t, b.CheckProjectBudgetLimit(ctx, "proj-1"))

		assert.Equal(t, []int{100}, sink.percents(), "one warning per period however many checks run")
		assert.Equal(t, "2026-12", sink.events[0].Period)
	})

	t.Run("USE-069 a blocking budget reports the crossing and refuses the run", func(t *testing.T) {
		_, rdb := newMiniredisClient(t)
		sink := &thresholdSink{}
		store := newFakeCostStore()
		store.budget, store.action, store.spend = 1000, BudgetActionBlock, 1000
		b := newTestBudgetChecker(t, store).WithThresholds(NewThresholdNotifier(rdb, sink.record, nil))

		require.ErrorIs(t, b.CheckProjectBudgetLimit(ctx, "proj-1"), ErrBudgetExhausted)

		assert.Equal(t, []int{100}, sink.percents())
	})
}

func TestPercentReached(t *testing.T) {
	t.Run("USE-015 the percent check saturates instead of wrapping on huge counters", func(t *testing.T) {
		assert.True(t, percentReached(math.MaxInt64, 100, 100))
		assert.True(t, percentReached(math.MaxInt64/100+1, math.MaxInt64, 80))
		assert.False(t, percentReached(-1, 100, 80))
		assert.False(t, percentReached(10, 0, 80))
		assert.False(t, percentReached(10, 100, 0))
	})
}

func TestThresholdTTL(t *testing.T) {
	t.Run("USE-069 a daily period keeps its dedup key 36 hours and a monthly one 62 days", func(t *testing.T) {
		assert.Equal(t, usageThresholdDailyTTL(), usageThresholdTTLFor("2026-12-10"))
		assert.Equal(t, usageThresholdMonthlyTTL(), usageThresholdTTLFor("2026-12"))
		assert.Equal(t, usageThresholdMonthlyTTL(), usageThresholdTTLFor("2026-W50"), "an unknown cadence takes the longer TTL")
	})

	t.Run("USE-069 the bucket list is strictly ascending", func(t *testing.T) {
		assert.Equal(t, [3]int{80, 90, 100}, thresholdPercents)
		assert.Panics(t, func() { mustAscendingThresholdPercents([3]int{80, 80, 100}) })
		assert.Panics(t, func() { mustAscendingThresholdPercents([3]int{0, 90, 100}) })
	})
}
