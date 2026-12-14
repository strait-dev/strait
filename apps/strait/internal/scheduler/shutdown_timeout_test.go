package scheduler

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestComponentTracker_WaitWithTimeout exercises the table-driven fast-exit,
// slow-but-in-window, and beyond-deadline paths. Uses a non-zero timeout so
// the default clamp isn't in play.
func TestComponentTracker_WaitWithTimeout(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name         string
		components   []func()
		timeout      time.Duration
		wantTimedOut int
	}{
		{
			name: "all_fast_exits",
			components: []func(){
				func() {},
				func() { time.Sleep(5 * time.Millisecond) },
			},
			timeout:      200 * time.Millisecond,
			wantTimedOut: 0,
		},
		{
			name: "one_past_deadline",
			components: []func(){
				func() {},
				func() { time.Sleep(300 * time.Millisecond) },
			},
			timeout:      80 * time.Millisecond,
			wantTimedOut: 1,
		},
		{
			name: "all_past_deadline",
			components: []func(){
				func() { time.Sleep(300 * time.Millisecond) },
				func() { time.Sleep(300 * time.Millisecond) },
			},
			timeout:      50 * time.Millisecond,
			wantTimedOut: 2,
		},
		{
			name: "DUR-370 a component that stopped is not counted behind a stuck one",
			components: []func(){
				func() { time.Sleep(300 * time.Millisecond) },
				func() {},
				func() { time.Sleep(5 * time.Millisecond) },
			},
			timeout:      80 * time.Millisecond,
			wantTimedOut: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var tracker componentTracker

			for i, fn := range tc.components {
				name := tc.name + "-" + string(rune('a'+i))
				startComponent(context.Background(), &tracker, name, func(context.Context) { fn() })
			}

			start := time.Now()
			got := tracker.stop(context.Background(), tc.timeout)
			elapsed := time.Since(start)
			require.Equal(t, tc.
				wantTimedOut,
				got)

			// Wall-clock must be bounded by a single timeout window, not
			// len(components)*timeout. Allow a generous slack for CI.
			maxAllowed := tc.timeout + 150*time.Millisecond
			require.LessOrEqual(t, elapsed, maxAllowed)

			// Wait for every component, so no goroutines leak into the next
			// subtest or the test harness.
			if len(tc.components) > 0 {
				waitForComponents(t, &tracker)
			}
		})
	}
}

func TestComponentTracker_DefaultShutdownTimeout(t *testing.T) {
	t.Parallel()

	require.Equal(t, 15*time.Second, defaultComponentShutdownTimeout)
}

// TestComponentTracker_TrackRunsEachComponent verifies that each tracked
// component runs once, also when several share a name.
func TestComponentTracker_TrackRunsEachComponent(t *testing.T) {
	t.Parallel()
	var tracker componentTracker
	var ran atomic.Int32

	for range 5 {
		tracker.track(context.Background(), "worker", func(context.Context) { ran.Add(1) })
	}

	waitForComponents(t, &tracker)
	require.EqualValues(t, 5, ran.Load())
}
