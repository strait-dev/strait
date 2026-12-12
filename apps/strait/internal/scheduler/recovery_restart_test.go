package scheduler

import (
	"bytes"
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// useRestartPolicy swaps the package policy for the test. Not for parallel
// tests: the policy and exitFunc are package state.
func useRestartPolicy(t *testing.T, p restartPolicy) *atomic.Int32 {
	t.Helper()
	origPolicy, origExit := componentRestartPolicy, exitFunc
	exitCalls := &atomic.Int32{}
	componentRestartPolicy = p
	exitFunc = func(int) { exitCalls.Add(1) }
	t.Cleanup(func() {
		componentRestartPolicy, exitFunc = origPolicy, origExit
	})
	return exitCalls
}

//nolint:paralleltest // replaces the package variable exitFunc
func TestDUR314_ASchedulerComponentPanicRestartsTheComponent(t *testing.T) {
	// Not parallel: mutates package-level componentRestartPolicy and exitFunc.

	t.Run("DUR-314 a panic restarts the component and the process stays up", func(t *testing.T) {
		exits := useRestartPolicy(t, restartPolicy{initialBackoff: time.Millisecond, maxBackoff: 5 * time.Millisecond, maxPanics: 5, window: time.Minute})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var attempts atomic.Int32
		var wg conc.WaitGroup
		safeGoWithContext(ctx, sentrySchedulerMetadata{}, &wg, "flaky", func(c context.Context) {
			if attempts.Add(1) <= 2 {
				panic("transient")
			}
			<-c.Done()
		})

		require.Eventually(t, func() bool { return attempts.Load() == 3 }, 5*time.Second, time.Millisecond,
			"the component runs again after each panic")
		cancel()
		wg.Wait()
		assert.Zero(t, exits.Load(), "two panics inside the budget do not end the process")
	})

	t.Run("DUR-314 a component that keeps panicking ends the process once its budget is spent", func(t *testing.T) {
		exits := useRestartPolicy(t, restartPolicy{initialBackoff: time.Millisecond, maxBackoff: 2 * time.Millisecond, maxPanics: 3, window: time.Minute})

		var attempts atomic.Int32
		var wg conc.WaitGroup
		safeGoWithContext(context.Background(), sentrySchedulerMetadata{}, &wg, "broken", func(context.Context) {
			attempts.Add(1)
			panic("always")
		})
		wg.Wait()

		assert.EqualValues(t, 3, attempts.Load(), "the budget is the number of panics")
		assert.EqualValues(t, 1, exits.Load())
	})

	t.Run("DUR-314 panics older than the window do not count against the budget", func(t *testing.T) {
		exits := useRestartPolicy(t, restartPolicy{initialBackoff: 30 * time.Millisecond, maxBackoff: 30 * time.Millisecond, maxPanics: 2, window: 10 * time.Millisecond})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var attempts atomic.Int32
		var wg conc.WaitGroup
		safeGoWithContext(ctx, sentrySchedulerMetadata{}, &wg, "slow-burn", func(context.Context) {
			if attempts.Add(1) >= 5 {
				cancel()
				return
			}
			panic("occasional")
		})
		wg.Wait()

		assert.EqualValues(t, 5, attempts.Load())
		assert.Zero(t, exits.Load())
	})

	t.Run("DUR-314 a shutdown during the backoff does not restart the component", func(t *testing.T) {
		exits := useRestartPolicy(t, restartPolicy{initialBackoff: time.Hour, maxBackoff: time.Hour, maxPanics: 5, window: time.Hour})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var attempts atomic.Int32
		var wg conc.WaitGroup
		safeGoWithContext(ctx, sentrySchedulerMetadata{}, &wg, "stopping", func(context.Context) {
			attempts.Add(1)
			cancel()
			panic("during shutdown")
		})

		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the component is still waiting out its backoff after shutdown began")
		}
		assert.EqualValues(t, 1, attempts.Load())
		assert.Zero(t, exits.Load())
	})
}

//nolint:paralleltest // replaces package state and the default logger
func TestSchedulerStopAfterAComponentRestarted(t *testing.T) {
	// Not parallel: mutates package-level componentRestartPolicy and exitFunc.
	newScheduler := func(deadline time.Duration) *Scheduler {
		return &Scheduler{componentShutdownTimeout: deadline}
	}
	// stopped runs Stop and reports whether it returned in time.
	stopped := func(wg *conc.WaitGroup, s *Scheduler) bool {
		done := make(chan struct{})
		wg.Go(func() {
			defer close(done)
			s.Stop()
		})
		select {
		case <-done:
			return true
		case <-time.After(2 * time.Second):
			return false
		}
	}
	quick := restartPolicy{initialBackoff: time.Millisecond, maxBackoff: 5 * time.Millisecond, maxPanics: 5, window: time.Minute}

	t.Run("DUR-431 a component that restarted and then ignores its context is named at the deadline", func(t *testing.T) {
		useRestartPolicy(t, quick)
		var logs bytes.Buffer
		restore := setDefaultTestLogger(&logs)
		var wg conc.WaitGroup
		s := newScheduler(50 * time.Millisecond)
		release, running := make(chan struct{}), make(chan struct{})
		var attempts atomic.Int32
		s.tracker.track(t.Context(), &s.wg, "stuck_after_panic", func(context.Context) {
			if attempts.Add(1) == 1 {
				panic("transient")
			}
			close(running)
			<-release
		})
		<-running

		inTime := stopped(&wg, s)
		close(release)
		wg.Wait()
		s.wg.Wait()
		restore()

		assert.True(t, inTime, "Stop waited past its deadline")
		assert.Contains(t, logs.String(), "scheduler component exceeded shutdown deadline")
		assert.Contains(t, logs.String(), "component=stuck_after_panic")
		assert.Contains(t, logs.String(), "timed_out_components=1")
	})

	t.Run("DUR-432 a component that restarted and ends cleanly panics no second time", func(t *testing.T) {
		exits := useRestartPolicy(t, quick)
		var logs bytes.Buffer
		restore := setDefaultTestLogger(&logs)
		var wg conc.WaitGroup
		s := newScheduler(5 * time.Second)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var attempts atomic.Int32
		running := make(chan struct{})
		s.tracker.track(ctx, &s.wg, "ends_after_panic", func(c context.Context) {
			if attempts.Add(1) == 1 {
				panic("transient")
			}
			close(running)
			<-c.Done()
		})
		<-running
		select {
		case <-s.tracker.items[0].done:
			t.Error("the component counts as ended while it runs")
		default:
		}

		cancel()
		inTime := stopped(&wg, s)
		wg.Wait()
		s.wg.Wait()
		restore()

		assert.True(t, inTime)
		assert.EqualValues(t, 2, attempts.Load())
		assert.Equal(t, 1, strings.Count(logs.String(), "scheduler component panicked"))
		assert.Contains(t, logs.String(), "timed_out_components=0")
		assert.Zero(t, exits.Load())
	})
}
