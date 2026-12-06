package scheduler

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Anomaly Monitor Tests.

// TestAnomalyMonitor_ZeroInterval verifies that a zero interval gets clamped to the default.
func TestAnomalyMonitor_ZeroInterval(t *testing.T) {
	t.Parallel()
	s := &mockAnomalyMonitorStore{}
	am := NewAnomalyMonitor(s, 0)
	require.Equal(t, 15*
		time.
			Minute, am.
		interval,
	)
}

// TestAnomalyMonitor_NegativeInterval verifies that a negative interval gets clamped to the default.
func TestAnomalyMonitor_NegativeInterval(t *testing.T) {
	t.Parallel()
	s := &mockAnomalyMonitorStore{}
	am := NewAnomalyMonitor(s, -5*time.Second)
	require.Equal(t, 15*
		time.
			Minute, am.
		interval,
	)
}

// Budget Monitor Tests.

// Stats Aggregator Tests.

// TestStatsAggregator_NilStore verifies that NewStatsAggregator does not panic with a nil store.
func TestStatsAggregator_NilStore(t *testing.T) {
	t.Parallel()
	// Passing nil should not panic during construction.
	sa := NewStatsAggregator(nil)
	require.NotNil(t, sa)
}

// Grace Period Enforcer Tests.
