package scheduler

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

// safeGoWithContext runs fn under the restart policy of the components, in the group of a test.
func safeGoWithContext(ctx context.Context, meta sentrySchedulerMetadata, wg *tasks.Group, name string, fn func(context.Context)) {
	wg.Go(func() { superviseComponent(ctx, meta, name, fn) })
}

func safeGo(wg *tasks.Group, name string, fn func()) {
	safeGoWithContext(context.Background(), sentrySchedulerMetadata{}, wg, name, func(context.Context) { fn() })
}

// startComponent tracks fn and returns once it runs: a stop keeps a component that has not
// started from starting.
func startComponent(ctx context.Context, tracker *componentTracker, name string, fn func(context.Context)) {
	running := make(chan struct{})
	tracker.track(ctx, name, func(ctx context.Context) {
		close(running)
		fn(ctx)
	})
	<-running
}

// waitForComponents waits for the components that outlived a stop.
func waitForComponents(t *testing.T, tracker *componentTracker) {
	t.Helper()
	require.NoError(t, tracker.scope.Close(context.Background()))
}

//nolint:paralleltest // replaces package state and the default logger
func TestSchedulerStopOwnsItsComponents(t *testing.T) {
	// Not parallel: mutates package-level componentRestartPolicy and exitFunc.
	t.Run("DUR-370 a stop before a start, and a second stop, return at once", func(t *testing.T) {
		s := &Scheduler{}
		s.Stop()
		startComponent(t.Context(), &s.tracker, "loop", func(ctx context.Context) { <-ctx.Done() })
		s.Stop()
		s.Stop()
		waitForComponents(t, &s.tracker)
	})

	t.Run("DUR-370 a stop ends the components when the context of the start did not", func(t *testing.T) {
		var tracker componentTracker
		startComponent(context.Background(), &tracker, "loop", func(ctx context.Context) { <-ctx.Done() })
		assert.Zero(t, tracker.stop(context.Background(), 5*time.Second))
	})

	t.Run("DUR-370 a component started on an ended context is a clean stop", func(t *testing.T) {
		var logs bytes.Buffer
		restore := setDefaultTestLogger(&logs)
		ended, cancel := context.WithCancel(t.Context())
		cancel()
		var tracker componentTracker
		tracker.track(ended, "late", func(context.Context) { t.Error("it must not start") })
		got := tracker.stop(context.Background(), 5*time.Second)
		restore()
		assert.Zero(t, got)
		assert.Empty(t, logs.String())
	})

	t.Run("DUR-314 a component that gives up after its panics does not stop the others", func(t *testing.T) {
		exits := useRestartPolicy(t, restartPolicy{initialBackoff: time.Millisecond, maxBackoff: time.Millisecond, maxPanics: 2, window: time.Minute})
		var tracker componentTracker
		var other atomic.Bool
		startComponent(t.Context(), &tracker, "healthy", func(ctx context.Context) {
			<-ctx.Done()
			other.Store(true)
		})
		tracker.track(t.Context(), "broken", func(context.Context) { panic("bad row") })
		require.Eventually(t, func() bool { return exits.Load() == 1 }, 5*time.Second, time.Millisecond)
		assert.False(t, other.Load(), "the healthy component still runs")
		assert.Zero(t, tracker.stop(context.Background(), 5*time.Second))
		assert.True(t, other.Load())
	})
}
