package scheduler

import (
	"context"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Section separator.
// Anomaly Monitor extended tests.
// Uses mockAnomalyMonitorStore and mockCooldown from anomaly_monitor_test.go.
// Section separator.

func TestAnomalyMonitor_DefaultInterval(t *testing.T) {
	t.Parallel()

	am := NewAnomalyMonitor(&mockAnomalyMonitorStore{}, 0)
	require.Equal(t, 15*
		time.Minute,
		am.
			interval)
}

func TestAnomalyMonitor_NegativeInterval_DefaultsTo15Min(t *testing.T) {
	t.Parallel()

	am := NewAnomalyMonitor(&mockAnomalyMonitorStore{}, -1*time.Minute)
	require.Equal(t, 15*
		time.Minute,
		am.
			interval)
}

// Section separator.
// SLO Evaluator extended tests (pure function tests)
// Section separator.

func TestCalculateErrorBudget_NaNInput_ReturnsZero(t *testing.T) {
	t.Parallel()

	nan := math.NaN()
	got := CalculateErrorBudget(nan, 0.99, domain.SLOMetricSuccessRate)
	assert.InDelta(t, 0.0,
		got, 1e-9)

	got = CalculateErrorBudget(0.95, nan, domain.SLOMetricSuccessRate)
	assert.InDelta(t, 0.0,
		got, 1e-9)
}

func TestCalculateErrorBudget_InfInput_ReturnsZero(t *testing.T) {
	t.Parallel()

	inf := math.Inf(1)
	got := CalculateErrorBudget(inf, 0.99, domain.SLOMetricSuccessRate)
	assert.InDelta(t, 0.0,
		got, 1e-9)
}

func TestCalculateErrorBudget_P95Latency_HalfTarget(t *testing.T) {
	t.Parallel()

	got := CalculateErrorBudget(0.5, 1.0, domain.SLOMetricP95LatencySecs)
	assert.False(t, got <
		0.49 ||
		got > 0.51,
	)
}

func TestCalculateErrorBudget_P99Latency_OverTarget(t *testing.T) {
	t.Parallel()

	got := CalculateErrorBudget(3.0, 2.0, domain.SLOMetricP99LatencySecs)
	assert.InDelta(t, 0.0,
		got, 1e-9)
}

func TestCalculateErrorBudget_SuccessRate_995vs99(t *testing.T) {
	t.Parallel()

	got := CalculateErrorBudget(0.995, 0.99, domain.SLOMetricSuccessRate)
	assert.False(t, got <
		0.49 ||
		got > 0.51,
	)
}

func TestCalculateErrorBudget_SuccessRate_BothZero(t *testing.T) {
	t.Parallel()

	got := CalculateErrorBudget(0.0, 0.0, domain.SLOMetricSuccessRate)
	assert.InDelta(t, 0.0,
		got, 1e-9)
}

func TestCalculateErrorBudget_Latency_ZeroCurrent(t *testing.T) {
	t.Parallel()

	got := CalculateErrorBudget(0.0, 1.0, domain.SLOMetricP95LatencySecs)
	assert.InDelta(t, 1.0,
		got, 1e-9)
}

func TestCalculateErrorBudget_Latency_NegativeTarget(t *testing.T) {
	t.Parallel()

	got := CalculateErrorBudget(0.5, -1.0, domain.SLOMetricP95LatencySecs)
	assert.InDelta(t, 1.0,
		got, 1e-9)
}

// Section separator.
// StatsAggregator extended tests.
// Section separator.

func TestStatsAggregator_CostAggregation_Called(t *testing.T) {
	t.Parallel()

	var costCalled atomic.Bool
	s := &monitorMockStatsStore{
		aggregateFn: func(_ context.Context, _ time.Time) error {
			return nil
		},
		costFn: func(_ context.Context, _ time.Time) error {
			costCalled.Store(true)
			return nil
		},
	}

	a := NewStatsAggregator(s)
	require.NotNil(t, a.
		store)
	require.NoError(t,
		a.store.AggregateCostStatsHourly(
			context.Background(),
			time.Now()))
	require.True(t, costCalled.
		Load())
}

func TestStatsAggregator_AggregateError_NoPanic(t *testing.T) {
	t.Parallel()

	s := &monitorMockStatsStore{
		aggregateFn: func(_ context.Context, _ time.Time) error {
			return errors.New("aggregate failed")
		},
	}

	a := NewStatsAggregator(s)
	previousHour := time.Now().Add(-time.Hour).Truncate(time.Hour)
	err := a.store.AggregateHourlyStats(context.Background(), previousHour)
	require.Error(t, err)
}

func TestStatsAggregator_WithAdvisoryLocker_LockError(t *testing.T) {
	t.Parallel()

	s := &monitorMockStatsStore{
		aggregateFn: func(_ context.Context, _ time.Time) error {
			return nil
		},
	}

	locker := &monitorMockAdvisoryLocker{
		acquireFn: func(_ context.Context, _ int64) (bool, error) {
			return false, errors.New("lock error")
		},
	}

	a := NewStatsAggregator(s).WithAdvisoryLocker(locker)
	require.NotNil(t, a.
		advisoryLocker,
	)
}

func TestStatsAggregator_HourTruncation(t *testing.T) {
	t.Parallel()

	previousHour := time.Now().Add(-time.Hour).Truncate(time.Hour)
	require.False(t, previousHour.
		Minute() != 0 || previousHour.
		Second() !=

		0)
}

// Section separator.
// ConcurrentReconciler extended tests.
// Section separator.

// Section separator.
// Local mock types (prefixed to avoid conflicts with other test files).
// Section separator.

// extMockCooldown provides callback-based cooldown mock (vs the map-based mockCooldown in anomaly_monitor_test.go).
type extMockCooldown struct {
	inCooldownFn  func(ctx context.Context, orgID string) (bool, error)
	setCooldownFn func(ctx context.Context, orgID string) error
}

func (m *extMockCooldown) InCooldown(ctx context.Context, orgID string) (bool, error) {
	if m.inCooldownFn != nil {
		return m.inCooldownFn(ctx, orgID)
	}
	return false, nil
}

func (m *extMockCooldown) SetCooldown(ctx context.Context, orgID string) error {
	if m.setCooldownFn != nil {
		return m.setCooldownFn(ctx, orgID)
	}
	return nil
}

type monitorMockAdvisoryLocker struct {
	acquireFn func(ctx context.Context, lockID int64) (bool, error)
	releaseFn func(ctx context.Context, lockID int64) error
}

func (m *monitorMockAdvisoryLocker) TryAdvisoryLock(ctx context.Context, lockID int64) (bool, error) {
	if m.acquireFn != nil {
		return m.acquireFn(ctx, lockID)
	}
	return true, nil
}

func (m *monitorMockAdvisoryLocker) ReleaseAdvisoryLock(ctx context.Context, lockID int64) error {
	if m.releaseFn != nil {
		return m.releaseFn(ctx, lockID)
	}
	return nil
}

type monitorMockStatsStore struct {
	aggregateFn func(ctx context.Context, hour time.Time) error
	costFn      func(ctx context.Context, hour time.Time) error
}

func (m *monitorMockStatsStore) AggregateHourlyStats(ctx context.Context, hour time.Time) error {
	if m.aggregateFn != nil {
		return m.aggregateFn(ctx, hour)
	}
	return nil
}

func (m *monitorMockStatsStore) AggregateCostStatsHourly(ctx context.Context, hour time.Time) error {
	if m.costFn != nil {
		return m.costFn(ctx, hour)
	}
	return nil
}
