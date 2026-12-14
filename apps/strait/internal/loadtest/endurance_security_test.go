//go:build loadtest

package loadtest

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

func TestStartTrackedLoadtestTriggerBoundsAndDrains(t *testing.T) {
	t.Parallel()

	concWG := tasks.New(t)
	defer concWG.Wait()
	load := tick.Open(t.Context(), tick.NoLimit)
	slots := make(chan struct{}, 1)
	release := make(chan struct{})
	started := make(chan struct{}, 1)

	ok := startTrackedLoadtestTrigger(context.Background(), load.Group(), slots, func(context.Context) error {
		started <- struct{}{}
		<-release
		return nil
	}, nil, nil)
	require.True(t, ok)

	<-started

	secondReturned := make(chan struct{})
	concWG.Go(func() {
		_ = startTrackedLoadtestTrigger(context.Background(), load.Group(), slots, func(context.Context) error {
			started <- struct{}{}
			return nil
		}, nil, nil)
		close(secondReturned)
	})

	select {
	case <-secondReturned:
		require.Fail(t, "second trigger should wait for an in-flight slot")
	case <-time.After(50 * time.Millisecond):
	}

	// The second trigger joins the load once the first frees its slot, so the load
	// closes only after that.
	close(release)
	select {
	case <-secondReturned:
	case <-time.After(time.Second):
		require.Fail(t, "second trigger did not start after the first drained")
	}
	require.NoError(t, load.Close(t.Context()))
}

func TestSleepWithContextReturnsOnCancellation(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	require.False(t, sleepWithContext(ctx,
		time.Hour),
	)

	require.LessOrEqual(t, time.Since(start), 100*time.Millisecond)
}

func TestRecordLongRunOutcomeCountsOnlyCompletedTerminalStatus(t *testing.T) {
	t.Parallel()

	var completed, failed atomic.Int32
	recordLongRunOutcome("completed", nil, &completed, &failed)
	recordLongRunOutcome("failed", nil, &completed, &failed)
	recordLongRunOutcome("completed", errors.New("poll timeout"), &completed, &failed)
	require.EqualValues(t, 1,

		completed.
			Load())
	require.EqualValues(t, 2,

		failed.Load())
}

func TestRecordLongRunOutcomeDoesNotCountAcceptedSubmissionAsCompleted(t *testing.T) {
	t.Parallel()

	var completed, failed atomic.Int32
	recordLongRunOutcome("", nil, &completed, &failed)
	require.EqualValues(t, 0,

		completed.
			Load())
	require.EqualValues(t, 1,

		failed.Load())
}

func TestEnduranceLongRunsUseTriggerAndWait(t *testing.T) {
	t.Parallel()

	data, err := os.ReadFile("endurance.go")
	require.NoError(t,

		err)

	source := string(data)
	require.Contains(t, source, "h.TriggerAndWait(ctx, testutil.ID(\"loadtest-project\"), slowProcessJobID")
	require.NotContains(t, source, "h.TriggerJob(ctx, testutil.ID(\"loadtest-project\"), slowProcessJobID")
}
