package scheduler

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

func TestSchedulerStop_ReturnsAfterComponentTimeout(t *testing.T) {
	t.Parallel()
	concWG := tasks.New(t)
	defer concWG.Wait()
	store := &mockSchedulerStore{
		cron:   &mockCronStore{},
		poller: &mockPollerStore{},
		reaper: &mockReaperStore{},
		index:  &mockIndexMaintenanceStore{},
	}
	s := New(context.Background(), testSchedulerConfig(), store, &mockQueue{}, nil, nil)
	s.componentShutdownTimeout = 50 * time.Millisecond

	blocked := make(chan struct{})
	startComponent(context.Background(), &s.tracker, "stuck_component", func(context.Context) {
		<-blocked
	})

	start := time.Now()
	done := make(chan struct{})
	concWG.Go(func() {
		s.Stop()
		close(done)
	})

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		require.Fail(t, "Stop did not return after the configured timeout")
	}
	require.LessOrEqual(t, time.
		Since(start),
		250*time.
			Millisecond,
	)

	close(blocked)
	waitForComponents(t, &s.tracker)
}

//nolint:paralleltest // swaps the default logger
func TestSchedulerStop_NoTimeoutWhenComponentsExitCleanly(t *testing.T) {
	store := &mockSchedulerStore{
		cron:   &mockCronStore{},
		poller: &mockPollerStore{},
		reaper: &mockReaperStore{},
		index:  &mockIndexMaintenanceStore{},
	}
	s := New(context.Background(), testSchedulerConfig(), store, &mockQueue{}, nil, nil)
	s.componentShutdownTimeout = 200 * time.Millisecond

	var logs bytes.Buffer
	restore := setDefaultTestLogger(&logs)
	defer restore()

	release := make(chan struct{})
	startComponent(context.Background(), &s.tracker, "clean_component", func(context.Context) {
		<-release
	})
	time.AfterFunc(35*time.Millisecond, func() {
		close(release)
	})

	start := time.Now()
	s.Stop()
	elapsed := time.Since(start)
	require.GreaterOrEqual(t, elapsed,
		20*
			time.Millisecond,
	)
	require.LessOrEqual(t, elapsed,
		250*time.
			Millisecond,
	)
	require.NotContains(t,
		logs.String(), "scheduler component exceeded shutdown deadline")
}

//nolint:paralleltest // swaps the default logger
func TestSchedulerStop_ReportsTimedOutComponentCount(t *testing.T) {
	store := &mockSchedulerStore{
		cron:   &mockCronStore{},
		poller: &mockPollerStore{},
		reaper: &mockReaperStore{},
		index:  &mockIndexMaintenanceStore{},
	}
	s := New(context.Background(), testSchedulerConfig(), store, &mockQueue{}, nil, nil)
	s.componentShutdownTimeout = 40 * time.Millisecond

	var logs bytes.Buffer
	restore := setDefaultTestLogger(&logs)
	defer restore()

	blocked := make(chan struct{})
	startComponent(context.Background(), &s.tracker, "stuck_a", func(context.Context) { <-blocked })
	startComponent(context.Background(), &s.tracker, "stuck_b", func(context.Context) { <-blocked })

	s.Stop()

	output := logs.String()
	require.Contains(t, output, "component=stuck_a")
	require.Contains(t, output, "component=stuck_b")
	require.Contains(t, output, "timed_out_components=2")

	close(blocked)
	waitForComponents(t, &s.tracker)
}

func setDefaultTestLogger(buf *bytes.Buffer) func() {
	prev := slog.Default()
	logger := slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	slog.SetDefault(logger)
	return func() {
		slog.SetDefault(prev)
	}
}
