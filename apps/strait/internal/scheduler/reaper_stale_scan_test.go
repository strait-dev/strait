package scheduler

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestReaperStaleScanTicks: DUR-006. The reaper looks for runs whose heartbeat
// stopped four times in each stale threshold, so a dead process's runs wait for
// the threshold plus a quarter of it and not plus a whole maintenance interval.
// The rest of the maintenance cycle keeps its own interval.
func TestReaperStaleScanTicks(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		interval  time.Duration
		threshold time.Duration
		tick      time.Duration
		cycleEach int
	}{
		{name: "shipped timings", interval: 30 * time.Second, threshold: 20 * time.Second, tick: 5 * time.Second, cycleEach: 6},
		{name: "the interval is shorter than a quarter of the threshold", interval: time.Second, threshold: 20 * time.Second, tick: time.Second, cycleEach: 1},
		{name: "harness timings", interval: time.Second, threshold: 4 * time.Second, tick: time.Second, cycleEach: 1},
		{name: "a ratio that does not divide", interval: 30 * time.Second, threshold: 28 * time.Second, tick: 6 * time.Second, cycleEach: 5},
		{name: "a long threshold", interval: 30 * time.Second, threshold: time.Hour, tick: 30 * time.Second, cycleEach: 1},
		{name: "a tiny interval keeps its tick", interval: time.Millisecond, threshold: time.Minute, tick: time.Millisecond, cycleEach: 1},
		{name: "no threshold keeps the interval", interval: 30 * time.Second, threshold: 0, tick: 30 * time.Second, cycleEach: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tick, cycleEach := reaperScanTicks(tt.interval, tt.threshold)
			assert.Equal(t, tt.tick, tick)
			assert.Equal(t, tt.cycleEach, cycleEach)
			assert.Equal(t, tt.interval, tick*time.Duration(cycleEach), "a full cycle still runs once each interval")
		})
	}
}

// TestReaperScansStaleRunsMoreOftenThanItRunsTheCycle drives the loop with
// short timings and counts what each tick reads: stale runs every tick, and the
// rest of the cycle (the expired runs) every cycleEach-th.
func TestReaperScansStaleRunsMoreOftenThanItRunsTheCycle(t *testing.T) {
	t.Parallel()
	var stale, expired atomic.Int64
	store := &mockReaperStore{
		listStaleRunsFn: func(context.Context, time.Duration) ([]domain.JobRun, error) {
			stale.Add(1)
			return nil, nil
		},
		listExpiredRunsFn: func(context.Context) ([]domain.JobRun, error) {
			expired.Add(1)
			return nil, nil
		},
	}
	// A 600 ms cycle with a 200 ms threshold ticks every 100 ms (not under the
	// 100 ms floor), six ticks to a cycle.
	r := NewReaper(store, 600*time.Millisecond, 200*time.Millisecond, 0, 0, false, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.Job().Run(ctx)
	}()
	require.Eventually(t, func() bool { return stale.Load() >= 12 }, 5*time.Second, 10*time.Millisecond)
	cancel()
	<-done

	assert.Positive(t, expired.Load(), "the cycle still runs")
	assert.GreaterOrEqual(t, stale.Load(), 2*expired.Load(),
		"stale runs are read %d times and the cycle runs %d times", stale.Load(), expired.Load())
}
