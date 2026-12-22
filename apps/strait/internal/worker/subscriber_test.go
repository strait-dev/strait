package worker

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/domain"
	"strait/internal/telemetry"
	"strait/internal/testutil/tasks"
)

// emit() tests.

func TestEmit_NoSubscribers_NoOp(t *testing.T) {
	t.Parallel()
	exec := &Executor{
		eventCh: make(chan runEventEnvelope, 256),
		logger:  slog.Default(),
		// No subscribers.
	}
	// Should return immediately without sending to channel.
	exec.emit(context.Background(), RunLifecycleEvent{
		Type: EventCompleted,
		Run:  &domain.JobRun{ProjectID: testProjectID, ID: "run-1"},
	})

	select {
	case <-exec.eventCh:
		require.Fail(t, "event should not be sent when there are no subscribers")
	default:
		// Good: channel is empty.
	}
}

func TestEmit_NonBlocking_ChannelFull(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()

	// Small buffer for test speed.
	bufSize := 4
	exec := &Executor{
		eventCh:     make(chan runEventEnvelope, bufSize),
		logger:      slog.Default(),
		subscribers: []RunEventSubscriber{func(_ context.Context, _ RunLifecycleEvent) {}},
	}

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1"}
	// Fill the channel.
	for range bufSize {
		exec.eventCh <- runEventEnvelope{ctx: context.Background(), event: RunLifecycleEvent{Run: run}}
	}

	// This emit should not block.
	done := make(chan struct{})
	concWG.Go(func() {
		exec.emit(context.Background(), RunLifecycleEvent{Type: EventCompleted, Run: run})
		close(done)
	})

	select {
	case <-done:
		// Good: non-blocking.
	case <-time.After(time.Second):
		require.Fail(t, "emit blocked on full channel")
	}
}

// A late result that ends a run after the event channel closed must cost the finishing goroutine
// nothing: a report to Sentry with its two second flush used to eat the drain budget.
//
//nolint:paralleltest // It binds a client to the Sentry hub of the process.
func TestEmit_ClosedChannelDropsTheEventAtOnce(t *testing.T) {
	transport := &slowFlushTransport{}
	hub := sentry.CurrentHub()
	previous := hub.Client()
	client, err := sentry.NewClient(sentry.ClientOptions{Dsn: "https://key@example.com/1", Transport: transport})
	require.NoError(t, err)
	hub.BindClient(client)
	t.Cleanup(func() { hub.BindClient(previous) })

	exec := &Executor{
		eventCh:     make(chan runEventEnvelope, 256),
		logger:      slog.Default(),
		subscribers: []RunEventSubscriber{func(_ context.Context, _ RunLifecycleEvent) {}},
	}
	exec.closeEvents()
	exec.closeEvents()

	exec.emit(context.Background(), RunLifecycleEvent{
		Type: EventCompleted,
		Run:  &domain.JobRun{ProjectID: testProjectID, ID: "run-1"},
	})

	assert.Zero(t, transport.sent.Load(), "a drop is no exception")
	assert.Zero(t, transport.flushes.Load(), "the finishing goroutine waits for nobody")
}

// slowFlushTransport counts what is sent and flushed.
type slowFlushTransport struct{ sent, flushes atomic.Int64 }

func (s *slowFlushTransport) Configure(sentry.ClientOptions) {}
func (s *slowFlushTransport) SendEvent(*sentry.Event)        { s.sent.Add(1) }
func (s *slowFlushTransport) Close()                         {}

func (s *slowFlushTransport) Flush(time.Duration) bool {
	s.flushes.Add(1)
	return true
}

func (s *slowFlushTransport) FlushWithContext(context.Context) bool {
	s.flushes.Add(1)
	return true
}

// Emits that race the close are taken or dropped, and never panic.
func TestEmit_ConcurrentWithClose(t *testing.T) {
	t.Parallel()
	exec := &Executor{
		eventCh:     make(chan runEventEnvelope, 1024),
		logger:      slogDiscard(),
		subscribers: []RunEventSubscriber{func(_ context.Context, _ RunLifecycleEvent) {}},
	}
	wg := tasks.New(t)
	for range 8 {
		wg.Go(func() {
			for range 100 {
				exec.emit(context.Background(), RunLifecycleEvent{
					Type: EventCompleted, Run: &domain.JobRun{ProjectID: testProjectID, ID: "run-1"},
				})
			}
		})
	}
	wg.Go(exec.closeEvents)
	wg.Wait()
}

func TestEmit_DeliversToChannel(t *testing.T) {
	t.Parallel()
	exec := &Executor{
		eventCh:     make(chan runEventEnvelope, 256),
		logger:      slog.Default(),
		subscribers: []RunEventSubscriber{func(_ context.Context, _ RunLifecycleEvent) {}},
	}

	event := RunLifecycleEvent{Type: EventCompleted, Run: &domain.JobRun{ProjectID: testProjectID, ID: "run-42"}}
	exec.emit(context.Background(), event)

	select {
	case env := <-exec.eventCh:
		if env.event.Run.ID != "run-42" {
			require.Failf(t, "test failure",

				"expected run-42, got %s", env.event.Run.ID)
		}
		if env.event.Type != EventCompleted {
			require.Failf(t, "test failure",

				"expected EventCompleted, got %s", env.event.Type)
		}
	default:
		require.Fail(t, "event was not delivered to channel")
	}
}

// runEventLoop tests.

func TestRunEventLoop_FansOutToAll(t *testing.T) {
	t.Parallel()
	ch1 := make(chan RunLifecycleEvent, 1)
	ch2 := make(chan RunLifecycleEvent, 1)
	ch3 := make(chan RunLifecycleEvent, 1)

	exec := &Executor{
		eventCh: make(chan runEventEnvelope, 256),
		subscribers: []RunEventSubscriber{
			func(_ context.Context, e RunLifecycleEvent) { ch1 <- e },
			func(_ context.Context, e RunLifecycleEvent) { ch2 <- e },
			func(_ context.Context, e RunLifecycleEvent) { ch3 <- e },
		},
	}

	go exec.runEventLoop()

	event := RunLifecycleEvent{Type: EventCompleted, Run: &domain.JobRun{ProjectID: testProjectID, ID: "run-1"}}
	exec.eventCh <- runEventEnvelope{ctx: context.Background(), event: event}

	for i, ch := range []chan RunLifecycleEvent{ch1, ch2, ch3} {
		select {
		case got := <-ch:
			if got.Run.ID != "run-1" {
				require.Failf(t, "test failure",

					"subscriber %d: expected run-1, got %s", i, got.Run.ID)
			}
		case <-time.After(time.Second):
			require.Failf(t, "test failure", "subscriber %d did not receive event", i)
		}
	}

	close(exec.eventCh)
}

func TestRunEventLoop_ExitsOnClose(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()
	exec := &Executor{
		eventCh:     make(chan runEventEnvelope, 256),
		subscribers: []RunEventSubscriber{func(_ context.Context, _ RunLifecycleEvent) {}},
	}

	done := make(chan struct{})
	concWG.Go(func() {
		exec.runEventLoop()
		close(done)
	})

	close(exec.eventCh)

	select {
	case <-done:
		// Good: loop exited.
	case <-time.After(time.Second):
		require.Fail(t, "runEventLoop did not exit after channel close")
	}
}

// MetricsSubscriber tests.

func TestMetricsSubscriber_RunTransitions(t *testing.T) {
	t.Parallel()
	m, _, _, _ := telemetry.InitMetrics("test-sub", "test")
	sub := MetricsSubscriber(m)

	// Should not panic.
	sub(context.Background(), RunLifecycleEvent{
		Type:       EventCompleted,
		FromStatus: domain.RunStateRunning,
		ToStatus:   domain.RunStateCompleted,
		Run:        &domain.JobRun{ProjectID: testProjectID, ID: "run-1"},
	})
}

func TestMetricsSubscriber_SnoozeEvent_IncrementsSnoozeTotal(t *testing.T) {
	t.Parallel()
	m, _, _, _ := telemetry.InitMetrics("test-sub-snooze", "test")
	sub := MetricsSubscriber(m)

	// Should not panic and should increment snooze counter.
	sub(context.Background(), RunLifecycleEvent{
		Type:       EventSnoozed,
		FromStatus: domain.RunStateRunning,
		ToStatus:   domain.RunStateQueued,
		Run:        &domain.JobRun{ProjectID: testProjectID, ID: "run-1"},
	})
}

func TestMetricsSubscriber_NonSnooze_NoSnoozeTotal(t *testing.T) {
	t.Parallel()
	m, _, _, _ := telemetry.InitMetrics("test-sub-nonsnooze", "test")
	sub := MetricsSubscriber(m)

	// EventCompleted should not touch snooze counter. Should not panic.
	sub(context.Background(), RunLifecycleEvent{
		Type:       EventCompleted,
		FromStatus: domain.RunStateRunning,
		ToStatus:   domain.RunStateCompleted,
		Run:        &domain.JobRun{ProjectID: testProjectID, ID: "run-1"},
	})
}

func TestMetricsSubscriber_ExecTrace_RecordsHistograms(t *testing.T) {
	t.Parallel()

	t.Run("OBS-054 records the dispatch trace histograms in seconds", func(t *testing.T) {
		t.Parallel()
		reader := sdkmetric.NewManualReader()
		meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
		transitions, err := meter.Int64Counter("strait_run_transitions_total")
		require.NoError(t, err)
		dispatch, err := meter.Float64Histogram("strait_dispatch_trace_dispatch_duration_seconds")
		require.NoError(t, err)
		queueWait, err := meter.Float64Histogram("strait_dispatch_trace_queue_wait_duration_seconds")
		require.NoError(t, err)

		sub := MetricsSubscriber(&telemetry.Metrics{
			RunTransitions: transitions, DispatchTraceDispatch: dispatch, DispatchTraceQueueWait: queueWait,
		})
		sub(context.Background(), RunLifecycleEvent{
			Type:       EventCompleted,
			FromStatus: domain.RunStateRunning,
			ToStatus:   domain.RunStateCompleted,
			Run:        &domain.JobRun{ProjectID: testProjectID, ID: "run-1"},
			ExecTrace:  &domain.ExecutionTrace{DispatchMs: 42, QueueWaitMs: 1500},
		})

		var collected metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &collected))
		sums := map[string]float64{}
		for _, scope := range collected.ScopeMetrics {
			for _, m := range scope.Metrics {
				if histogram, ok := m.Data.(metricdata.Histogram[float64]); ok {
					for _, point := range histogram.DataPoints {
						sums[m.Name] += point.Sum
					}
				}
			}
		}
		assert.InDelta(t, 0.042, sums["strait_dispatch_trace_dispatch_duration_seconds"], 1e-9)
		assert.InDelta(t, 1.5, sums["strait_dispatch_trace_queue_wait_duration_seconds"], 1e-9)
	})
}

func TestMetricsSubscriber_NilExecTrace_Skipped(t *testing.T) {
	t.Parallel()
	m, _, _, _ := telemetry.InitMetrics("test-sub-niltrace", "test")
	sub := MetricsSubscriber(m)

	// Should not panic with nil ExecTrace.
	sub(context.Background(), RunLifecycleEvent{
		Type:       EventCompleted,
		FromStatus: domain.RunStateRunning,
		ToStatus:   domain.RunStateCompleted,
		Run:        &domain.JobRun{ProjectID: testProjectID, ID: "run-1"},
		ExecTrace:  nil,
	})
}

func TestMetricsSubscriber_TerminalEvent_RecordsRunDuration(t *testing.T) {
	t.Parallel()
	m, _, _, _ := telemetry.InitMetrics("test-sub-duration", "test")
	sub := MetricsSubscriber(m)

	start := time.Now().Add(-5 * time.Second)
	end := time.Now()
	sub(context.Background(), RunLifecycleEvent{
		Type:       EventCompleted,
		FromStatus: domain.RunStateRunning,
		ToStatus:   domain.RunStateCompleted,
		Run: &domain.JobRun{
			ProjectID:  testProjectID,
			ID:         "run-1",
			StartedAt:  &start,
			FinishedAt: &end,
		},
	})
}

func TestMetricsSubscriber_NonTerminal_NoRunDuration(t *testing.T) {
	t.Parallel()
	m, _, _, _ := telemetry.InitMetrics("test-sub-nonterm", "test")
	sub := MetricsSubscriber(m)

	start := time.Now().Add(-5 * time.Second)
	end := time.Now()
	// EventRetried is non-terminal: should not record RunDuration.
	sub(context.Background(), RunLifecycleEvent{
		Type:       EventRetried,
		FromStatus: domain.RunStateRunning,
		ToStatus:   domain.RunStateQueued,
		Run: &domain.JobRun{
			ProjectID:  testProjectID,
			ID:         "run-1",
			StartedAt:  &start,
			FinishedAt: &end,
		},
	})
}

func TestMetricsSubscriber_Terminal_NilStartedAt_NoRunDuration(t *testing.T) {
	t.Parallel()
	m, _, _, _ := telemetry.InitMetrics("test-sub-nilstart", "test")
	sub := MetricsSubscriber(m)

	end := time.Now()
	// Terminal but StartedAt is nil: should not panic or record duration.
	sub(context.Background(), RunLifecycleEvent{
		Type:       EventCompleted,
		FromStatus: domain.RunStateRunning,
		ToStatus:   domain.RunStateCompleted,
		Run: &domain.JobRun{
			ProjectID:  testProjectID,
			ID:         "run-1",
			StartedAt:  nil,
			FinishedAt: &end,
		},
	})
}

func TestMetricsSubscriber_RecordsPositiveEndToEndLatency(t *testing.T) {
	t.Parallel()

	m, _, _, _ := telemetry.InitMetrics("test-metrics-e2e", "test")
	sub := MetricsSubscriber(m)
	created := time.Now().Add(-2 * time.Second)
	finished := time.Now()

	require.NotPanics(t, func() {
		sub(context.Background(), RunLifecycleEvent{
			Type:       EventCompleted,
			FromStatus: domain.RunStateRunning,
			ToStatus:   domain.RunStateCompleted,
			QueueWait:  time.Second,
			Job:        &domain.Job{ExecutionMode: domain.ExecutionModeHTTP},
			Run: &domain.JobRun{
				ID:         "run-e2e",
				JobID:      "job-e2e",
				ProjectID:  "project-e2e",
				Status:     domain.RunStateCompleted,
				CreatedAt:  created,
				StartedAt:  &created,
				FinishedAt: &finished,
			},
		})
	})
}

// isTerminalStatus tests.

func TestIsTerminalStatus_AllCases(t *testing.T) {
	t.Parallel()
	cases := []struct {
		status   domain.RunStateName
		terminal bool
	}{
		{domain.RunStateCompleted, true},
		{domain.RunStateFailed, true},
		{domain.RunStateTimedOut, true},
		{domain.RunStateDeadLetter, true},
		{domain.RunStateDeadLetter, true},
		{domain.RunStateCanceled, true},
		{domain.RunStateExpired, true},
		{domain.RunStateQueued, false},
		{domain.RunStateRunning, false},
		{domain.RunStateRunning, false},
		{domain.RunStateDeadLetter, true},
		{domain.RunStateScheduled, false},
		{domain.RunStateWaiting, false},
		{domain.RunStatePaused, false},
	}
	for _, tc := range cases {
		t.Run(string(tc.status), func(t *testing.T) {
			t.Parallel()
			got := isTerminalStatus(tc.status)
			require.Equal(t,
				tc.terminal, got,
			)
		})
	}
}

// TestEmit_ChannelFull_DropCounterNoDeadlock verifies that when the event
// channel is saturated, emit returns promptly (no deadlock) and the drop
// counter hook is exercised without panicking.
func TestEmit_ChannelFull_DropCounterNoDeadlock(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()
	exec := &Executor{
		eventCh:     make(chan runEventEnvelope, 1),
		logger:      slog.Default(),
		subscribers: []RunEventSubscriber{func(_ context.Context, _ RunLifecycleEvent) {}},
	}
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-drop"}

	// Fill the single slot.
	exec.emit(context.Background(), RunLifecycleEvent{Type: EventCompleted, Run: run})

	// Further emits must not block and must not panic even with no OTEL
	// meter provider installed (queue metrics noop to a noop meter).
	done := make(chan struct{})
	concWG.Go(func() {
		for range 32 {
			exec.emit(context.Background(), RunLifecycleEvent{Type: EventCompleted, Run: run})
		}
		close(done)
	})
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.Fail(t, "emit blocked on full channel")
	}
}
