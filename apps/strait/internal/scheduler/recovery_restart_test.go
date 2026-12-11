package scheduler

import (
	"context"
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
