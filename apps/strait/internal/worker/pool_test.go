package worker

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

func TestNewPool_MinimumConcurrency(t *testing.T) {
	t.Parallel()
	p0 := NewPool(0)
	require.Equal(t, 1, p0.Available())

	_ = p0.Shutdown(context.Background())

	pNeg := NewPool(-1)
	require.Equal(t, 1, pNeg.Available())

	_ = pNeg.Shutdown(context.Background())
}

func TestPool_Submit_ExecutesWork(t *testing.T) {
	t.Parallel()
	p := NewPool(1)
	done := make(chan struct{})

	p.Submit(context.Background(), func() {
		close(done)
	})

	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "work not executed within timeout")
	}

	_ = p.Shutdown(context.Background())
}

func TestPool_ConcurrencyLimit(t *testing.T) {
	t.Parallel()
	p := NewPool(2)
	block := make(chan struct{})
	started := make(chan struct{}, 3)

	task := func() {
		started <- struct{}{}
		<-block
	}

	p.Submit(context.Background(), task)
	p.Submit(context.Background(), task)

	for range 2 {
		select {
		case <-started:
		case <-time.After(time.Second):
			require.Fail(t, "expected first two tasks to start")
		}
	}
	require.Equal(t, 2, p.ActiveCount())

	close(block)
	_ = p.Shutdown(context.Background())
}

func TestPool_Shutdown_WaitsForInFlight(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()
	p := NewPool(1)
	started := make(chan struct{})
	release := make(chan struct{})

	p.Submit(context.Background(), func() {
		close(started)
		<-release
	})

	select {
	case <-started:
	case <-time.After(time.Second):
		require.Fail(t, "task did not start")
	}

	shutdownReturned := make(chan struct{})
	concWG.Go(func() {
		_ = p.Shutdown(context.Background())
		close(shutdownReturned)
	})

	select {
	case <-shutdownReturned:
		require.Fail(t, "Shutdown returned before in-flight task completed")
	case <-time.After(150 * time.Millisecond):
	}

	close(release)

	select {
	case <-shutdownReturned:
	case <-time.After(time.Second):
		require.Fail(t, "Shutdown did not return after task completion")
	}
}

func TestPool_Submit_CanceledContext(t *testing.T) {
	t.Parallel()
	p := NewPool(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var ran atomic.Bool
	p.Submit(ctx, func() {
		ran.Store(true)
	})

	time.Sleep(50 * time.Millisecond)
	require.False(t,
		ran.Load())

	_ = p.Shutdown(context.Background())
}

func TestPool_ActiveCount(t *testing.T) {
	t.Parallel()
	p := NewPool(5)
	release := make(chan struct{})
	started := make(chan struct{}, 2)

	task := func() {
		started <- struct{}{}
		<-release
	}

	p.Submit(context.Background(), task)
	p.Submit(context.Background(), task)

	for range 2 {
		select {
		case <-started:
		case <-time.After(time.Second):
			require.Fail(t, "tasks did not start in time")
		}
	}
	require.Equal(t, 2, p.ActiveCount())

	close(release)
	_ = p.Shutdown(context.Background())
}

func TestPool_Shutdown_RespectsContext(t *testing.T) {
	t.Parallel()
	p := NewPool(1)
	started := make(chan struct{})

	p.Submit(context.Background(), func() {
		close(started)
		time.Sleep(5 * time.Second)
	})

	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err := p.Shutdown(ctx)
	require.Error(t,
		err)
	require.ErrorIs(t,
		err, context.DeadlineExceeded)
}

func TestPool_Shutdown_ReturnsNilOnSuccess(t *testing.T) {
	t.Parallel()
	p := NewPool(1)
	done := make(chan struct{})
	p.Submit(context.Background(), func() { close(done) })
	<-done

	err := p.Shutdown(context.Background())
	require.NoError(
		t, err)
}

func TestPool_Metrics(t *testing.T) {
	t.Parallel()
	p := NewPool(2)
	release := make(chan struct{})
	started := make(chan struct{}, 2)

	p.Submit(context.Background(), func() {
		started <- struct{}{}
		<-release
	})
	p.Submit(context.Background(), func() {
		started <- struct{}{}
		<-release
	})

	<-started
	<-started
	require.EqualValues(t, 2, p.RunningWorkers())
	require.EqualValues(t, 2, p.SubmittedTasks())

	close(release)
	_ = p.Shutdown(context.Background())
	require.EqualValues(t, 2, p.CompletedTasks())
	require.EqualValues(t, 2, p.SuccessfulTasks())
}

func TestPool_WithQueueSize(t *testing.T) {
	t.Parallel()
	p := NewPool(1, WithQueueSize(2))
	block := make(chan struct{})
	started := make(chan struct{})

	p.Submit(context.Background(), func() {
		close(started)
		<-block
	})
	<-started

	p.Submit(context.Background(), func() { <-block })
	p.Submit(context.Background(), func() { <-block })

	close(block)
	_ = p.Shutdown(context.Background())
	require.EqualValues(t, 3, p.SubmittedTasks())
}

// The executor claims again when a task finishes, so the slot must read free by then: the pool's own
// counters still include the task there, and a poll that found none free dropped the wake.
func TestRUNS351_ASlotIsFreeWhenItsTaskAsksForMoreWork(t *testing.T) {
	t.Parallel()
	p := NewPool(1)

	freed := make(chan int, 1)
	p.submit(t.Context(), func() {}, func() { freed <- p.Available() })

	require.Equal(t, 1, <-freed)
	require.NoError(t, p.Shutdown(context.Background()))
}

// The counters feed strait_worker_pool metrics: each accepted task ends in one of them, and a
// task that a stop turned away while its Submit waited counts as submitted and dropped.
func TestRUNS463_TheCountersOfAPool(t *testing.T) {
	t.Parallel()
	p := NewPool(1, WithQueueSize(1))
	release := make(chan struct{})
	started := make(chan struct{})
	p.Submit(t.Context(), func() {
		close(started)
		<-release
	})
	<-started
	p.Submit(t.Context(), func() { panic("a task broke") })
	require.EqualValues(t, 1, p.RunningWorkers())
	require.EqualValues(t, 1, p.WaitingTasks())

	group := tasks.New(t)
	var ran atomic.Bool
	group.Go(func() { p.Submit(t.Context(), func() { ran.Store(true) }) }) // the queue is full
	require.Eventually(t, func() bool { return p.taken.Load() == 3 }, 5*time.Second, time.Millisecond)
	time.Sleep(20 * time.Millisecond) // from the slot it took to the wait for the queue

	ended, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, p.Shutdown(ended), context.Canceled)
	group.Wait()                                      // the stop answers the Submit that waited
	p.Submit(t.Context(), func() { ran.Store(true) }) // and a later one is in no counter
	require.True(t, p.busy())

	close(release)
	require.NoError(t, p.Shutdown(t.Context()))
	require.NoError(t, p.Shutdown(t.Context()))
	require.False(t, p.busy())
	require.False(t, ran.Load())
	require.Equal(t, map[string]uint64{"submitted": 3, "completed": 2, "successful": 1, "failed": 1, "dropped": 1}, map[string]uint64{
		"submitted": p.SubmittedTasks(), "completed": p.CompletedTasks(), "successful": p.SuccessfulTasks(),
		"failed": p.FailedTasks(), "dropped": p.DroppedTasks(),
	})
	require.Zero(t, p.RunningWorkers())
	require.Zero(t, p.WaitingTasks())
}

// A run that ends just after the deadline of a shutdown still saves its result before the
// process closes its database pool.
func TestRUNS465_AShutdownOutOfTimeWaitsForATaskThatEndsInTheGrace(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := NewPool(1)
		var saved atomic.Bool
		p.Submit(t.Context(), func() {
			time.Sleep(poolStopGrace / 2)
			saved.Store(true)
		})
		ended, cancel := context.WithCancel(t.Context())
		cancel()
		start := time.Now()
		require.ErrorIs(t, p.Shutdown(ended), context.Canceled)
		require.True(t, saved.Load())
		require.Less(t, time.Since(start), poolStopGrace)
	})
}

// A claimed run in the queue starts although the context it was claimed under has ended, also
// after a shutdown ran out of time.
func TestRUNS464_AQueuedTaskOutlivesItsContextAndTheDeadline(t *testing.T) {
	t.Parallel()
	p := NewPool(1)
	release, started, ran := make(chan struct{}), make(chan struct{}), make(chan struct{})
	p.Submit(t.Context(), func() {
		close(started)
		<-release
	})
	<-started
	ctx, cancel := context.WithCancel(t.Context())
	p.Submit(ctx, func() { close(ran) })
	cancel()
	require.ErrorIs(t, p.Shutdown(ctx), context.Canceled)

	close(release)
	waitForSignal(t, ran, "the queued task did not run")
	require.NoError(t, p.Shutdown(t.Context()))
}
