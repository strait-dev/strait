package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"
)

// adaptive.go:Run -- context cancellation, error handling, probe updates

func TestAdaptiveRun_NilProbe_ReturnsImmediately(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()

	a := NewAdaptiveConcurrency(1, 10, 5)

	done := make(chan struct{})
	concWG.Go(func() {
		a.Run(t.Context(), time.Millisecond, nil, slog.Default())
		close(done)
	})

	select {
	case <-done:
		// expected: Run returns immediately for nil probe
	case <-time.After(time.Second):
		require.Fail(t, "Run did not return for nil probe")
	}
}

func TestAdaptiveRun_ContextCancellation(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()

	a := NewAdaptiveConcurrency(1, 100, 10)
	ctx, cancel := context.WithCancel(context.Background())

	var probeCalls atomic.Int32
	probe := func(_ context.Context) (int, float64, bool, error) {
		probeCalls.Add(1)
		return 0, 0.0, false, nil
	}

	done := make(chan struct{})
	concWG.Go(func() {
		a.Run(ctx, time.Millisecond, probe, slog.Default())
		close(done)
	})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if probeCalls.Load() >= 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()

	select {
	case <-done:
		if probeCalls.Load() == 0 {
			require.Fail(t,

				"probe was never called before cancellation")
		}
	case <-time.After(2 * time.Second):
		require.Fail(t, "Run did not exit after context cancellation")
	}
}

func TestAdaptiveRun_ProbeError_ContinuesPolling(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()

	a := NewAdaptiveConcurrency(1, 100, 10)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var callCount atomic.Int32
	probe := func(_ context.Context) (int, float64, bool, error) {
		n := callCount.Add(1)
		if n <= 3 {
			return 0, 0, false, fmt.Errorf("transient error %d", n)
		}
		// After errors, return a signal that should scale up.
		return 5000, 0.95, false, nil
	}

	done := make(chan struct{})
	concWG.Go(func() {
		a.Run(ctx, time.Millisecond, probe, slog.Default())
		close(done)
	})

	// Wait until the probe has been called enough times for the scale-up.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if callCount.Load() > 4 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	cancel()
	<-done
	require.Greater(t,
		callCount.Load(), int32(3))
	require.Greater(t,
		a.CurrentLimit(), 10)

	// After the successful probe with deep queue, limit should have increased.
}

func TestAdaptiveRun_ZeroInterval_DefaultsTo10s(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()

	a := NewAdaptiveConcurrency(1, 100, 10)
	ctx, cancel := context.WithCancel(context.Background())

	var probeCalls atomic.Int32
	probe := func(_ context.Context) (int, float64, bool, error) {
		probeCalls.Add(1)
		return 0, 0.0, false, nil
	}
	concWG.Go(func() {
		a.Run(ctx, 0, probe, nil) // zero interval, nil logger
	})

	// With a 10s default interval, no probe should fire in 50ms.
	time.Sleep(50 * time.Millisecond)
	cancel()
	require.LessOrEqual(t, probeCalls.
		Load(), int32(0),
	)
}

func TestAdaptiveRun_NilLogger_DoesNotPanic(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()

	a := NewAdaptiveConcurrency(1, 100, 10)
	ctx, cancel := context.WithCancel(context.Background())

	var probeCalls atomic.Int32
	probe := func(_ context.Context) (int, float64, bool, error) {
		probeCalls.Add(1)
		return 0, 0, false, errors.New("probe error with nil logger")
	}

	done := make(chan struct{})
	concWG.Go(func() {
		a.Run(ctx, time.Millisecond, probe, nil)
		close(done)
	})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if probeCalls.Load() >= 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()

	select {
	case <-done:
		// no panic
	case <-time.After(2 * time.Second):
		require.Fail(t, "Run did not exit")
	}
}

func TestAdaptiveRun_UpdatesLimit_WhenProbeSignalsLoad(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()

	a := NewAdaptiveConcurrency(1, 200, 10)
	ctx, cancel := context.WithCancel(context.Background())

	probe := func(_ context.Context) (int, float64, bool, error) {
		return 2000, 0.95, false, nil // deep queue, high utilization
	}

	done := make(chan struct{})
	concWG.Go(func() {
		a.Run(ctx, time.Millisecond, probe, slog.Default())
		close(done)
	})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if a.CurrentLimit() > 10 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	cancel()
	<-done
	require.Greater(t,
		a.CurrentLimit(), 10)
}

func TestAdaptiveConcurrency_ConcurrentAccess(t *testing.T) {
	t.Parallel()

	a := NewAdaptiveConcurrency(1, 1000, 50)
	var wg conc.WaitGroup
	for i := range 10 {
		wg.Go(func() {
			for j := range 100 {
				_ = a.Observe(i*100+j, float64(i)/10.0)
				_ = a.CurrentLimit()
			}
		})
	}

	wg.Wait()

	lim := a.CurrentLimit()
	require.False(t,
		lim < 1 || lim >
			1000)
}

func TestAdaptiveConcurrency_ZeroQueueDepth_ScaleDown(t *testing.T) {
	t.Parallel()

	a := NewAdaptiveConcurrency(1, 100, 1)
	// At minimum: two idle checks should not go below min.
	_ = a.Observe(0, 0.0)
	next := a.Observe(0, 0.0)
	require.Equal(t, 1, next)
}

func TestAdaptiveConcurrency_MaxQueueDepth_ScaleUp(t *testing.T) {
	t.Parallel()

	a := NewAdaptiveConcurrency(1, 50, 25)
	// Max int queue depth should not overflow.
	next := a.Observe(1<<30, 1.0)
	require.Equal(t, 50, next)
}

func TestAdaptiveConcurrency_RapidFluctuations(t *testing.T) {
	t.Parallel()

	a := NewAdaptiveConcurrency(5, 100, 20)

	// Rapidly alternate between deep queue and idle.
	for range 50 {
		a.Observe(5000, 0.99)
		a.Observe(0, 0.01)
	}

	lim := a.CurrentLimit()
	require.False(t,
		lim < 5 || lim >
			100)
}

func TestAdaptiveConcurrency_NegativeInterval_DefaultsGracefully(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()

	a := NewAdaptiveConcurrency(1, 10, 5)
	ctx, cancel := context.WithCancel(context.Background())

	probe := func(_ context.Context) (int, float64, bool, error) {
		return 0, 0.0, false, nil
	}
	concWG.Go(func() {
		a.Run(ctx, -1*time.Second, probe, slog.Default())
	})

	// Negative interval should be treated as 10s default.
	time.Sleep(50 * time.Millisecond)
	cancel()
}

// subscriber_clickhouse.go -- event transformation adversarial cases
