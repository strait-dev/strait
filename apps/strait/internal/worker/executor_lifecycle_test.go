package worker

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

// An in-flight run keeps its claim while it drains: heartbeats go on after claiming stops, and
// the run records its outcome before shutdown returns.
func TestExecutor_GracefulShutdown(t *testing.T) {
	t.Parallel()
	t.Run("RUNS-197 the run in flight finishes and announces itself", func(t *testing.T) {
		t.Parallel()
		jobStarted := make(chan struct{})
		jobCanProceed := make(chan struct{})
		release := sync.OnceFunc(func() { close(jobCanProceed) })

		var startedOnce sync.Once
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			startedOnce.Do(func() { close(jobStarted) })
			<-jobCanProceed
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok": true}`))
		}))
		defer ts.Close()

		var beats atomic.Int32
		store, transitions := shutdownTestStore(ts.URL)
		store.batchUpdateHeartbeatFn = func(context.Context, []string) error {
			beats.Add(1)
			return nil
		}

		var dequeueCount atomic.Int32
		q := &mockExecQueue{
			dequeueNFn: func(context.Context, int) ([]domain.JobRun, error) {
				if dequeueCount.Add(1) == 1 {
					return []domain.JobRun{*testRun(1)}, nil
				}
				return nil, nil
			},
		}

		exec := newTestExecutor(t, store, q, 5*time.Millisecond, ts.Client())
		var mu sync.Mutex
		var delivered []RunEventType
		exec.Subscribe(func(_ context.Context, event RunLifecycleEvent) {
			mu.Lock()
			defer mu.Unlock()
			delivered = append(delivered, event.Type)
		})

		wg := tasks.New(t)
		defer wg.Wait()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		defer release()
		wg.Go(func() { exec.Run(ctx) })

		waitForSignal(t, jobStarted, "timed out waiting for job to start")
		cancel()

		drained := make(chan struct{})
		var poolErr, err error
		wg.Go(func() {
			poolErr, err = exec.Drain(context.Background())
			close(drained)
		})

		waitForSignal(t, exec.done, "Run() did not exit after context cancellation")
		atStop := beats.Load()
		require.Eventually(t, func() bool { return beats.Load() >= atStop+3 }, 2*time.Second, time.Millisecond,
			"heartbeats stopped while a run was still in flight")

		release()
		waitForSignal(t, drained, "Drain() did not return")
		require.NoError(t, poolErr)
		require.NoError(t, err)
		assert.Equal(t, []string{"running->completed"}, transitions())
		// Metrics hang off these events, so a run that finishes during the drain is counted like any
		// other, before Drain returns.
		mu.Lock()
		defer mu.Unlock()
		assert.Contains(t, delivered, EventCompleted)
	})
}

// A claim that is under way when shutdown starts still reaches the pool: the claimed run is
// dispatched and finished, not left running for the reaper to count as a crash.
func TestExecutor_DrainRunsWhatAPollInFlightClaimed(t *testing.T) {
	t.Parallel()
	t.Run("RUNS-197 a claim in flight at the signal is still run", func(t *testing.T) {
		t.Parallel()
		claiming := make(chan struct{})
		finishClaim := make(chan struct{})
		release := sync.OnceFunc(func() { close(finishClaim) })

		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"ok": true}`))
		}))
		defer ts.Close()

		store, transitions := shutdownTestStore(ts.URL)
		var dequeueCount atomic.Int32
		q := &mockExecQueue{
			dequeueNFn: func(ctx context.Context, _ int) ([]domain.JobRun, error) {
				if dequeueCount.Add(1) != 1 {
					return nil, nil
				}
				close(claiming)
				// As with a database driver, a canceled statement loses its answer even when the
				// claim already committed.
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-finishClaim:
					return []domain.JobRun{*testRun(1)}, nil
				}
			},
		}

		exec := newTestExecutor(t, store, q, time.Hour, ts.Client())

		wg := tasks.New(t)
		defer wg.Wait()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		defer release()
		wg.Go(func() { exec.Run(ctx) })

		waitForSignal(t, claiming, "timed out waiting for the poll to claim")
		cancel()

		drained := make(chan struct{})
		var poolErr, err error
		wg.Go(func() {
			poolErr, err = exec.Drain(context.Background())
			close(drained)
		})

		// Time for a drain that does not wait for the claim to stop the pool under it.
		select {
		case <-drained:
			require.Fail(t, "Drain() returned while a claim was in flight")
		case <-time.After(100 * time.Millisecond):
		}
		release()

		waitForSignal(t, drained, "Drain() did not return")
		require.NoError(t, poolErr)
		require.NoError(t, err)
		assert.Equal(t, []string{"running->completed"}, transitions())
	})
}

// shutdownTestStore serves one job at endpoint and records the status transitions of its runs.
func shutdownTestStore(endpoint string) (mock *mockExecutorStore, statuses func() []string) {
	var mu sync.Mutex
	var seen []string
	store := &mockExecutorStore{}
	store.getJobFn = func(context.Context, string) (*domain.Job, error) {
		return testJob(endpoint, 3, 30), nil
	}
	store.updateRunStatusFn = func(_ context.Context, _ string, from, to domain.RunStateName, _ map[string]any) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, fmt.Sprintf("%s->%s", from, to))
		return nil
	}
	return store, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seen)
	}
}

func TestExecutor_Run_PollsOnWakeSignal(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()

	wake := make(chan struct{}, 1)
	polled := make(chan struct{}, 1)

	q := &mockExecQueue{
		dequeueNFn: func(_ context.Context, _ int) ([]domain.JobRun, error) {
			select {
			case polled <- struct{}{}:
			default:
			}
			return nil, nil
		},
	}

	pool := NewPool(1)
	defer func() { _ = pool.Shutdown(context.Background()) }()

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:     testRunTokenKey,
		Pool:              pool,
		Queue:             q,
		Wake:              wake,
		Store:             &mockExecutorStore{},
		PollInterval:      time.Hour,
		HeartbeatInterval: time.Hour,
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	concWG.Go(func() {
		exec.Run(ctx)
		close(done)
	})

	wake <- struct{}{}

	select {
	case <-polled:
	case <-time.After(time.Second):
		require.Fail(t, "expected poll to run after wake signal")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "executor did not stop after context cancel")
	}
}

// PERF-12: wakes that arrive within the gap of a poll become one poll at the end of the gap, and
// the first wake after a quiet spell polls at once.
func TestExecutor_Run_WakesWithinTheGapMakeOnePoll(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()

	const gap = 300 * time.Millisecond
	wake := make(chan struct{}, 16)
	var mu sync.Mutex
	var polledAt []time.Time

	q := &mockExecQueue{
		dequeueNFn: func(_ context.Context, _ int) ([]domain.JobRun, error) {
			mu.Lock()
			polledAt = append(polledAt, time.Now())
			mu.Unlock()
			return nil, nil
		},
	}
	pool := NewPool(1)
	defer func() { _ = pool.Shutdown(context.Background()) }()

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:     testRunTokenKey,
		Pool:              pool,
		Queue:             q,
		Wake:              wake,
		WakePollGap:       gap,
		Store:             &mockExecutorStore{},
		PollInterval:      time.Hour,
		HeartbeatInterval: time.Hour,
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	concWG.Go(func() {
		exec.Run(ctx)
		close(done)
	})

	polls := func() []time.Time {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(polledAt)
	}

	start := time.Now()
	for range 6 {
		wake <- struct{}{}
		time.Sleep(10 * time.Millisecond)
	}
	require.Eventually(t, func() bool { return len(polls()) >= 2 }, 2*time.Second, 5*time.Millisecond)
	time.Sleep(gap / 2)

	got := polls()
	require.Len(t, got, 2, "six wakes inside one gap are one poll at once and one at the end of the gap")
	assert.Less(t, got[0].Sub(start), gap/2, "the first wake polls at once")
	assert.GreaterOrEqual(t, got[1].Sub(got[0]), gap-20*time.Millisecond, "the held wakes poll when the gap has passed")

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "executor did not stop after context cancel")
	}
}

func TestExecutor_Run_DegradedModeShortensPollInterval(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()

	wake := make(chan struct{}, 1)
	degradedCh := make(chan struct{})
	pollCount := make(chan struct{}, 100)

	q := &mockExecQueue{
		dequeueNFn: func(_ context.Context, _ int) ([]domain.JobRun, error) {
			select {
			case pollCount <- struct{}{}:
			default:
			}
			return nil, nil
		},
	}

	pool := NewPool(1)
	defer func() { _ = pool.Shutdown(context.Background()) }()

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:        testRunTokenKey,
		Pool:                 pool,
		Queue:                q,
		Wake:                 wake,
		Degraded:             &mockDegradedNotifier{ch: degradedCh},
		DegradedPollInterval: 50 * time.Millisecond,
		Store:                &mockExecutorStore{},
		PollInterval:         time.Hour,
		HeartbeatInterval:    time.Hour,
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	concWG.Go(func() {
		exec.Run(ctx)
		close(done)
	})

	close(degradedCh)

	deadline := time.After(2 * time.Second)
	polls := 0
	for polls < 3 {
		select {
		case <-pollCount:
			polls++
		case <-deadline:
			require.Failf(t, "test failure", "expected at least 3 degraded polls, got %d", polls)
		}
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "executor did not stop after context cancel")
	}
}

type rearmDegradedNotifier struct {
	mu    sync.Mutex
	calls int
	chs   []<-chan struct{}
}

func (r *rearmDegradedNotifier) Degraded() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	idx := r.calls
	r.calls++
	if idx < len(r.chs) {
		return r.chs[idx]
	}
	return make(chan struct{})
}

func TestExecutor_DegradedRecoveryDoesNotReenterOnStaleChannel(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()

	wake := make(chan struct{}, 1)
	pollCount := atomic.Int64{}

	closedCh := make(chan struct{})
	close(closedCh)
	openCh := make(chan struct{})

	notifier := &rearmDegradedNotifier{
		chs: []<-chan struct{}{closedCh, openCh},
	}

	q := &mockExecQueue{
		dequeueNFn: func(_ context.Context, _ int) ([]domain.JobRun, error) {
			pollCount.Add(1)
			return nil, nil
		},
	}

	pool := NewPool(1)
	defer func() { _ = pool.Shutdown(context.Background()) }()

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:        testRunTokenKey,
		Pool:                 pool,
		Queue:                q,
		Wake:                 wake,
		Degraded:             notifier,
		DegradedPollInterval: 50 * time.Millisecond,
		Store:                &mockExecutorStore{},
		PollInterval:         time.Hour,
		HeartbeatInterval:    time.Hour,
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	concWG.Go(func() {
		exec.Run(ctx)
		close(done)
	})

	time.Sleep(200 * time.Millisecond)

	wake <- struct{}{}
	time.Sleep(100 * time.Millisecond)

	baseline := pollCount.Load()
	time.Sleep(300 * time.Millisecond)
	final := pollCount.Load()
	assert.LessOrEqual(t, final-
		baseline,
		int64(2))

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "executor did not stop after context cancel")
	}
}

func TestExecutor_Shutdown_NoInFlight_WRK111(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()

	exec := newTestExecutor(t, &mockExecutorStore{}, &mockExecQueue{}, time.Hour, nil)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	runDone := make(chan struct{})
	concWG.Go(func() {
		exec.Run(ctx)
		close(runDone)
	})

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), time.Second)
	defer shutdownCancel()
	require.NoError(
		t, exec.Shutdown(
			shutdownCtx),
	)

	select {
	case <-runDone:
	case <-time.After(time.Second):
		require.Fail(t, "executor Run did not stop after shutdown")
	}
}

func TestExecutor_Shutdown_WaitsForInFlight(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()

	pollStarted := make(chan struct{})
	allowPollExit := make(chan struct{})
	wake := make(chan struct{}, 1)

	q := &mockExecQueue{
		dequeueNFn: func(ctx context.Context, _ int) ([]domain.JobRun, error) {
			select {
			case <-pollStarted:
			default:
				close(pollStarted)
			}
			select {
			case <-allowPollExit:
				return nil, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}

	pool := NewPool(1)
	t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:     testRunTokenKey,
		Pool:              pool,
		Queue:             q,
		Wake:              wake,
		Store:             &mockExecutorStore{},
		PollInterval:      time.Hour,
		HeartbeatInterval: time.Hour,
	})

	runCtx, runCancel := context.WithCancel(context.Background())
	t.Cleanup(runCancel)
	runDone := make(chan struct{})
	concWG.Go(func() {
		exec.Run(runCtx)
		close(runDone)
	})

	wake <- struct{}{}
	waitForSignal(t, pollStarted, "poll did not start")

	shutdownDone := make(chan error, 1)
	concWG.Go(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutdownCancel()
		shutdownDone <- exec.Shutdown(shutdownCtx)
	})

	select {
	case err := <-shutdownDone:
		require.Failf(t, "test failure", "Shutdown returned early with err=%v", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(allowPollExit)

	select {
	case err := <-shutdownDone:
		if err != nil {
			require.Failf(t, "test failure",

				"Shutdown() error = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		require.Fail(t, "Shutdown did not return after poll completed")
	}

	select {
	case <-runDone:
	case <-time.After(time.Second):
		require.Fail(t, "executor Run did not stop after shutdown")
	}
}

func TestExecutor_Shutdown_Timeout(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()

	pollStarted := make(chan struct{})
	allowPollExit := make(chan struct{})
	wake := make(chan struct{}, 1)

	q := &mockExecQueue{
		dequeueNFn: func(ctx context.Context, _ int) ([]domain.JobRun, error) {
			select {
			case <-pollStarted:
			default:
				close(pollStarted)
			}
			select {
			case <-allowPollExit:
				return nil, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}

	pool := NewPool(1)
	t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:     testRunTokenKey,
		Pool:              pool,
		Queue:             q,
		Wake:              wake,
		Store:             &mockExecutorStore{},
		PollInterval:      time.Hour,
		HeartbeatInterval: time.Hour,
	})

	runCtx, runCancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	concWG.Go(func() {
		exec.Run(runCtx)
		close(runDone)
	})

	wake <- struct{}{}
	waitForSignal(t, pollStarted, "poll did not start")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer shutdownCancel()
	err := exec.Shutdown(shutdownCtx)
	require.ErrorIs(t,
		err, context.
			DeadlineExceeded)

	runCancel()
	close(allowPollExit)
	select {
	case <-runDone:
	case <-time.After(time.Second):
		require.Fail(t, "executor Run did not stop after cancel")
	}
}

func TestShutdown_WaitsForCallbacks(t *testing.T) {
	t.Parallel()

	var callbackCalled atomic.Bool
	callback := &mockPipelineCallback{
		onTerminalFn: func(_ context.Context, _ *domain.JobRun) error {
			time.Sleep(100 * time.Millisecond)
			callbackCalled.Store(true)
			return nil
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()

	store := &mockExecutorStore{}
	store.getJobFn = func(context.Context, string) (*domain.Job, error) {
		return testJob(server.URL, 1, 5), nil
	}

	var dequeued atomic.Bool
	q := &mockExecQueue{
		dequeueNFn: func(_ context.Context, _ int) ([]domain.JobRun, error) {
			if dequeued.CompareAndSwap(false, true) {
				return []domain.JobRun{*testRun(1)}, nil
			}
			return nil, nil
		},
	}

	pool := NewPool(4)
	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:     testRunTokenKey,
		Pool:              pool,
		Queue:             q,
		Store:             store,
		PollInterval:      50 * time.Millisecond,
		HeartbeatInterval: time.Hour,
		PipelineCallback:  callback,
		HTTPClient:        server.Client(),
	})

	ctx, cancel := context.WithCancel(context.Background())
	go exec.Run(ctx)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if callbackCalled.Load() {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	require.NoError(
		t, exec.Shutdown(
			shutdownCtx),
	)

	_ = pool.Shutdown(context.Background())
	require.True(t,
		callbackCalled.
			Load())
}

func TestShutdown_NoCallbacksNoDelay(t *testing.T) {
	t.Parallel()

	store := &mockExecutorStore{}
	q := &mockExecQueue{}

	pool := NewPool(4)
	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:     testRunTokenKey,
		Pool:              pool,
		Queue:             q,
		Store:             store,
		PollInterval:      time.Hour,
		HeartbeatInterval: time.Hour,
	})

	ctx, cancel := context.WithCancel(context.Background())
	go exec.Run(ctx)
	time.Sleep(50 * time.Millisecond)
	cancel()

	start := time.Now()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	require.NoError(
		t, exec.Shutdown(
			shutdownCtx),
	)

	_ = pool.Shutdown(context.Background())

	elapsed := time.Since(start)
	require.LessOrEqual(t, elapsed,
		2*
			time.Second,
	)
}

func TestClaimContext(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-197 a claim outlives the shutdown signal for the grace and no longer", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			ctx, signal := context.WithCancel(context.Background())
			claimCtx, end := claimContext(ctx, 0)
			defer end()

			signal()
			time.Sleep(claimShutdownGrace - time.Millisecond)
			synctest.Wait()
			require.NoError(t, claimCtx.Err())

			time.Sleep(time.Millisecond)
			synctest.Wait()
			require.ErrorIs(t, claimCtx.Err(), context.Canceled)
		})
	})
}

// The poll loop waits for its claim, so one that a dead database connection never answers used to end all
// claiming of the process.
func TestPoll_ClaimThatIsNeverAnsweredEnds(t *testing.T) {
	t.Parallel()
	t.Run("RUNS-197 the poll loop claims again after a claim the server never answers", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			var claims int
			q := &mockExecQueue{dequeueNFn: func(ctx context.Context, _ int) ([]domain.JobRun, error) {
				claims++
				if claims == 1 {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return nil, nil
			}}
			exec := newTestExecutor(t, &mockExecutorStore{}, q, time.Hour, nil)
			start := time.Now()

			exec.poll(context.Background())
			assert.Equal(t, defaultClaimTimeout, time.Since(start))
			exec.poll(context.Background())
			assert.Equal(t, 2, claims)
			require.NoError(t, exec.pool.Shutdown(context.Background()))
		})
	})
}

// PERF-12: the gap between wake-driven polls widens while polls fill up and narrows as they do not.
func TestNextWakePollGap(t *testing.T) {
	t.Parallel()
	const base, ceiling = 40 * time.Millisecond, 250 * time.Millisecond

	assert.Equal(t, 80*time.Millisecond, nextWakePollGap(base, base, ceiling, 20), "a full poll doubles the gap")
	assert.Equal(t, ceiling, nextWakePollGap(200*time.Millisecond, base, ceiling, 100), "the gap stops at the ceiling")
	assert.Equal(t, 100*time.Millisecond, nextWakePollGap(200*time.Millisecond, base, ceiling, 1), "a poll that claims little halves it")
	assert.Equal(t, base, nextWakePollGap(base, base, ceiling, 0), "the gap never goes under its base")
	assert.Equal(t, 80*time.Millisecond, nextWakePollGap(80*time.Millisecond, base, ceiling, 10), "a middling poll leaves it")
	assert.Equal(t, base, nextWakePollGap(base, base, 0, 50), "no ceiling means the gap does not grow")
	assert.Zero(t, nextWakePollGap(0, 0, ceiling, 50), "no base means every wake polls")
}

func TestExecutor_FullClaimAsksForTheNextOne(t *testing.T) {
	t.Parallel()
	t.Run("RUNS-418 a backlog of long runs fills the free slots without another wake", func(t *testing.T) {
		t.Parallel()
		const slots, batch = 8, 2
		allStarted := make(chan struct{})
		finish := make(chan struct{})
		var started atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if started.Add(1) == slots {
				close(allStarted)
			}
			<-finish
			_, _ = w.Write([]byte(`{"ok": true}`))
		}))
		defer ts.Close()

		var claimed atomic.Int32
		q := &mockExecQueue{dequeueNFn: func(_ context.Context, n int) ([]domain.JobRun, error) {
			assert.LessOrEqual(t, n, batch)
			runs := make([]domain.JobRun, 0, n)
			for range n {
				run := *testRun(1)
				run.ID = fmt.Sprintf("run-%d", claimed.Add(1))
				runs = append(runs, run)
			}
			return runs, nil
		}}

		store, _ := shutdownTestStore(ts.URL)
		pool := NewPool(slots)
		wake := make(chan struct{}, 1)
		exec := NewExecutor(ExecutorConfig{
			JWTSigningKey: testRunTokenKey, Pool: pool, Queue: q, Store: store, HTTPClient: ts.Client(),
			Wake: wake, MaxDequeueBatchSize: batch,
			PollInterval: time.Hour, HeartbeatInterval: time.Hour,
		})
		wg := tasks.New(t)
		defer wg.Wait()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		defer close(finish)
		wg.Go(func() { exec.Run(ctx) })

		wake <- struct{}{}
		waitForSignal(t, allStarted, "the free slots stayed empty beside a backlog")
		assert.Equal(t, int32(slots), claimed.Load(), "no claim once the slots are full")
	})
}
