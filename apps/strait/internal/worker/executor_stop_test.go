package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

// requireNoNewGoroutine waits for the idle goroutines of the pools too, which end a second or
// two after their last task.
func requireNoNewGoroutine(t *testing.T, before goleak.Option) {
	t.Helper()
	var left error
	require.Eventually(t, func() bool {
		left = goleak.Find(before)
		return left == nil
	}, 10*time.Second, 10*time.Millisecond)
	require.NoError(t, left)
}

// A drain whose budget ends while a customer does not answer returns at once and leaves the call
// alone. A later drain finds the work done.
//
//nolint:paralleltest // looks for the goroutines of the whole process
func TestRUNS460_ADrainReturnsSoonAfterItsDeadlineAndCutsNoCall(t *testing.T) {
	before := goleak.IgnoreCurrent()

	called, answer := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(answer) })
	var cut atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(called)
		select {
		case <-answer:
			_, _ = w.Write([]byte(`{"ok":true}`))
		case <-r.Context().Done():
			cut.Store(true)
		}
	}))
	defer server.Close()
	defer release()

	store, transitions := shutdownTestStore(server.URL)
	var claims, callbacks atomic.Int32
	q := &mockExecQueue{dequeueNFn: func(context.Context, int) ([]domain.JobRun, error) {
		if claims.Add(1) == 1 {
			return []domain.JobRun{*testRun(1)}, nil
		}
		return nil, nil
	}}
	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:     testRunTokenKey,
		Pool:              NewPool(2),
		Queue:             q,
		Store:             store,
		PollInterval:      time.Millisecond,
		HeartbeatInterval: time.Hour,
		HTTPClient:        server.Client(),
		WorkflowCallback: &mockWorkflowCallback{onTerminalFn: func(context.Context, *domain.JobRun) error {
			callbacks.Add(1)
			return nil
		}},
	})

	group := tasks.New(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	group.Go(func() { exec.Run(ctx) })
	waitForSignal(t, called, "the customer was not called")
	cancel()

	const budget = 100 * time.Millisecond
	short, stop := context.WithTimeout(context.WithoutCancel(t.Context()), budget)
	defer stop()
	start := time.Now()
	poolErr, err := exec.Drain(short)
	took := time.Since(start)
	require.ErrorIs(t, poolErr, context.DeadlineExceeded)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.GreaterOrEqual(t, took, budget)
	assert.Less(t, took, budget+poolStopGrace+400*time.Millisecond, "the hanging call does not hold the shutdown")
	assert.False(t, cut.Load(), "the call goes on")
	assert.Empty(t, transitions())
	assert.True(t, exec.pool.busy())

	release()
	for range 2 {
		poolErr, err = exec.Drain(t.Context())
		require.NoError(t, poolErr)
		require.NoError(t, err)
	}
	assert.False(t, cut.Load())
	assert.Equal(t, []string{"running->completed"}, transitions())
	assert.EqualValues(t, 1, callbacks.Load())

	group.Wait()
	exec.CloseCache()
	server.Client().CloseIdleConnections()
	server.Close()
	requireNoNewGoroutine(t, before)
}

// Work after a run that hangs costs the shutdown shutdownWaitTimeout and no more. The waiter
// holds nothing back: work that a late result brings is still taken.
func TestRUNS461_AwaitShutdownGivesUpOnWorkThatHangs(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var work afterRunWork
		hang := make(chan struct{})
		work.Go(t.Context(), "hangs", func() { <-hang })
		exec := &Executor{logger: noopLogger()}

		start := time.Now()
		require.NoError(t, exec.awaitShutdown(t.Context(), work.Wait, "still running"))
		assert.Equal(t, shutdownWaitTimeout, time.Since(start))

		short, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		require.ErrorIs(t, exec.awaitShutdown(short, work.Wait, "still running"), context.DeadlineExceeded)

		late := false
		work.Go(t.Context(), "late result", func() { late = true })
		close(hang)
		require.NoError(t, work.Wait(t.Context()))
		assert.True(t, late)
		time.Sleep(5 * time.Second) // the idle goroutines of the pool end
	})
}

// panicHeartbeatStore panics on its first write.
type panicHeartbeatStore struct {
	mockHeartbeatStore

	writes atomic.Int32
}

func (s *panicHeartbeatStore) BatchUpdateHeartbeat(ctx context.Context, ids []string) error {
	if s.writes.Add(1) == 1 {
		panic("the write broke")
	}
	return s.mockHeartbeatStore.BatchUpdateHeartbeat(ctx, ids)
}

// The claims of every run in flight rest on this loop.
func TestRUNS462_APanicInOneHeartbeatDoesNotEndTheOthers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := &panicHeartbeatStore{}
		beats := NewHeartbeatManager(st, time.Second)
		beats.Register("run-1")
		ctx, cancel := context.WithCancel(t.Context())
		var busy atomic.Bool
		busy.Store(true)
		group := tasks.New(t)
		group.Go(func() { beats.runWhileBusy(ctx, busy.Load) })

		time.Sleep(2500 * time.Millisecond)
		assert.Len(t, st.calls(), 1, "the beat after the panic is written")
		st.writes.Store(0) // the next write, in the drain, panics too
		cancel()
		time.Sleep(2500 * time.Millisecond)
		assert.Len(t, st.calls(), 2)
		busy.Store(false)
		group.Wait()
	})
}
