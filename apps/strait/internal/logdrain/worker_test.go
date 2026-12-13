package logdrain

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"strait/internal/domain"
)

func runIDs(events []domain.RunEvent) []string {
	return lo.Uniq(lo.Map(events, func(e domain.RunEvent, _ int) string { return e.RunID }))
}

// delivered counts how often each event reached the endpoint in an accepted
// request, given which answers were accepted.
func delivered(rec *drainReceiver, accepted func(call int, req drainRequest) bool) map[string]int {
	counts := map[string]int{}
	for i, req := range rec.snapshot() {
		if !accepted(i+1, req) {
			continue
		}
		for i := range req.events {
			event := &req.events[i]
			counts[event.ID]++
		}
	}
	return counts
}

func always(int, drainRequest) bool { return true }

func startWorker(t *testing.T, w *Worker) {
	t.Helper()
	var running conc.WaitGroup
	running.Go(func() { w.Run(context.Background()) })
	t.Cleanup(func() {
		w.Stop()
		running.Wait()
	})
}

func TestEVT195_BatchesCoverEveryRunAndEventOnce(t *testing.T) {
	t.Parallel()

	for runs, requests := range map[int]int{99: 1, 100: 1, 101: 2, 250: 3} {
		t.Run(fmt.Sprintf("EVT-195 %d runs go out once each in %d requests", runs, requests), func(t *testing.T) {
			t.Parallel()
			rec, srv := newDrainReceiver(t, nil)
			memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
			memory.feedRuns("proj-1", runs)
			w := NewWorker(memory, newTestService(), time.Hour)

			drainDue(t, w)

			ids := rec.eventIDs()
			require.Len(t, ids, runs)
			assert.True(t, slices.IsSorted(ids), "runs are sent in feed order")
			assert.Len(t, lo.Uniq(ids), runs)
			assert.Len(t, rec.snapshot(), requests)
		})
	}

	for _, events := range []int{999, 1000, 1001, 2500} {
		t.Run(fmt.Sprintf("EVT-195 a run of %d events is one request", events), func(t *testing.T) {
			t.Parallel()
			rec, srv := newDrainReceiver(t, nil)
			memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
			memory.feedRun("proj-1", "run-big", events)
			memory.feedRun("proj-1", "run-small", 1)
			w := NewWorker(memory, newTestService(), time.Hour)

			drainDue(t, w)

			assert.Len(t, rec.eventIDs(), events+1)
			assert.Len(t, lo.Uniq(rec.eventIDs()), events+1)
			requests := rec.snapshot()
			if events < defaultBatchEvents {
				require.Len(t, requests, 1)
				return
			}
			require.Len(t, requests, 2)
			assert.Equal(t, []string{"run-big"}, runIDs(requests[0].events))
		})
	}

	t.Run("EVT-195 EVT-196 a batch cut to fit is sent again as the same batch", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, func(call int, _ drainRequest) int {
			if call == 1 {
				return http.StatusServiceUnavailable
			}
			return http.StatusOK
		})
		memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
		for i := range 3 {
			memory.feedRun("proj-1", fmt.Sprintf("run-%d", i), 600)
		}
		w := NewWorker(memory, newTestService(), time.Hour)

		drainDue(t, w)
		// A run that finishes before the retry does not join the batch.
		memory.feedRun("proj-1", "run-late", 1)
		memory.makeDue()
		drainDue(t, w)

		requests := rec.snapshot()
		require.GreaterOrEqual(t, len(requests), 2)
		assert.Equal(t, requests[0].token, requests[1].token)
		assert.Equal(t, []string{"run-0"}, runIDs(requests[1].events))
		assert.Len(t, delivered(rec, func(call int, _ drainRequest) bool { return call > 1 }), 1801)
	})

	t.Run("EVT-200 a run fed twice and a run with no events send nothing extra", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, nil)
		memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
		memory.feedRun("proj-1", "run-a", 2)
		memory.feedRun("proj-1", "run-a", 2)
		memory.feedRun("proj-1", "run-empty", 0)
		w := NewWorker(memory, newTestService(), time.Hour)

		drainDue(t, w)
		memory.feedRun("proj-1", "run-empty-too", 0)
		drainDue(t, w)

		assert.Len(t, rec.eventIDs(), 2)
		assert.Len(t, rec.snapshot(), 1, "a batch without events is passed without a request")
		assert.Equal(t, int64(4), memory.cursor("drain-1").last)
	})
}

func TestEVT199_Restart(t *testing.T) {
	t.Parallel()

	t.Run("EVT-199 a restarted worker sends nothing that was already delivered", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, nil)
		memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
		memory.feedRuns("proj-1", 5)
		drainDue(t, NewWorker(memory, newTestService(), time.Hour))
		require.Len(t, rec.eventIDs(), 5)

		restarted := NewWorker(memory, newTestService(), time.Hour)
		drainDue(t, restarted)
		assert.Len(t, rec.eventIDs(), 5)

		memory.feedRun("proj-1", "run-after", 1)
		drainDue(t, restarted)
		assert.Len(t, rec.eventIDs(), 6)
	})

	t.Run("EVT-199 a crash before the cursor moves repeats the batch with its token", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, nil)
		memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
		memory.feedRuns("proj-1", 3)
		memory.fail["advance"] = errors.New("the process died")
		drainDue(t, NewWorker(memory, newTestService(), time.Hour))
		require.Len(t, rec.snapshot(), 1)

		delete(memory.fail, "advance")
		memory.feedRun("proj-1", "run-after", 1)
		memory.expireLeases()
		drainDue(t, NewWorker(memory, newTestService(), time.Hour))

		requests := rec.snapshot()
		require.Len(t, requests, 3)
		assert.Equal(t, requests[0].token, requests[1].token)
		assert.Equal(t, []string{"run-after"}, runIDs(requests[2].events))
	})

	t.Run("EVT-199 two nodes send each event once", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, nil)
		drains := make([]domain.LogDrain, 0, 8)
		for i := range 8 {
			drains = append(drains, testDrain(fmt.Sprintf("drain-%d", i), fmt.Sprintf("proj-%d", i), srv.URL))
		}
		memory := newMemoryStore(drains...)
		for _, drain := range drains {
			memory.feedRuns(drain.ProjectID, 40)
		}
		for range 2 {
			w := NewWorker(memory, newTestService(), time.Millisecond)
			w.batchRuns = 5
			startWorker(t, w)
		}

		require.Eventually(t, func() bool { return len(rec.eventIDs()) >= 320 }, 10*time.Second, time.Millisecond)
		time.Sleep(50 * time.Millisecond)

		counts := delivered(rec, always)
		assert.Len(t, counts, 320)
		for id, n := range counts {
			assert.Equal(t, 1, n, id)
		}
	})
}

func TestEVT196_FailuresBackOffAndLoseNothing(t *testing.T) {
	t.Parallel()

	t.Run("EVT-196 an outage is retried with a doubling delay and gives nothing up", func(t *testing.T) {
		t.Parallel()
		var down atomic.Bool
		down.Store(true)
		rec, srv := newDrainReceiver(t, func(int, drainRequest) int {
			if down.Load() {
				return http.StatusBadGateway
			}
			return http.StatusOK
		})
		memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
		memory.feedRuns("proj-1", 4)
		counter := &drainCounter{Int64Counter: noop.Int64Counter{}}
		w := NewWorker(memory, newTestService(), time.Hour).WithEventsCounter(counter)

		const attempts = 3 * failuresBeforeSplit
		for range attempts {
			drainDue(t, w)
			memory.makeDue()
		}

		assert.Equal(t, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}, memory.delays[:3])
		assert.Equal(t, retryCap, memory.delays[len(memory.delays)-1])
		assert.Zero(t, memory.cursor("drain-1").last)
		assert.Zero(t, counter.counts["dead"])
		assert.Len(t, lo.UniqBy(rec.snapshot(), func(r drainRequest) string { return r.token }), 1)

		down.Store(false)
		drainDue(t, w)
		assert.Len(t, delivered(rec, func(call int, _ drainRequest) bool { return call > attempts }), 4)
		// A long outage leaves the drain quick to split until a batch goes
		// through again.
		memory.feedRun("proj-1", "run-after", 1)
		drainDue(t, w)
		assert.Zero(t, memory.cursor("drain-1").failures)
	})

	t.Run("EVT-196 a batch that cannot be read is retried", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, nil)
		memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
		memory.feedRuns("proj-1", 2)
		memory.fail["list"] = errors.New("events query failed")
		w := NewWorker(memory, newTestService(), time.Hour)

		drainDue(t, w)
		assert.Zero(t, memory.cursor("drain-1").last)
		assert.Equal(t, 1, memory.cursor("drain-1").failures)

		delete(memory.fail, "list")
		memory.makeDue()
		drainDue(t, w)
		assert.Len(t, rec.eventIDs(), 2)
	})

	t.Run("EVT-243 a request that times out keeps the cursor", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			select {
			case <-time.After(2 * time.Second):
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(srv.Close)
		memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
		memory.feedRuns("proj-1", 1)
		service := newTestService()
		service.client.Timeout = 50 * time.Millisecond

		drainDue(t, NewWorker(memory, service, time.Hour))

		assert.Zero(t, memory.cursor("drain-1").last)
		assert.Equal(t, 1, memory.cursor("drain-1").failures)
	})
}

func TestEVT198_OneBadRunDoesNotBlockTheRest(t *testing.T) {
	t.Parallel()
	const bad = "proj-1-run-0006"
	holdsBad := func(req drainRequest) bool { return slices.Contains(runIDs(req.events), bad) }

	for _, status := range []int{http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity} {
		t.Run(fmt.Sprintf("EVT-197 EVT-198 a %d is narrowed to the run that causes it", status), func(t *testing.T) {
			t.Parallel()
			rec, srv := newDrainReceiver(t, func(_ int, req drainRequest) int {
				if holdsBad(req) {
					return status
				}
				return http.StatusOK
			})
			memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
			memory.feedRuns("proj-1", 20)
			counter := &drainCounter{Int64Counter: noop.Int64Counter{}}

			drainDue(t, NewWorker(memory, newTestService(), time.Hour).WithEventsCounter(counter))

			counts := delivered(rec, func(_ int, req drainRequest) bool { return !holdsBad(req) })
			assert.Len(t, counts, 19)
			for id, n := range counts {
				assert.Equal(t, 1, n, id)
			}
			assert.Equal(t, int64(1), counter.counts["dead"])
			assert.Equal(t, int64(20), memory.cursor("drain-1").last)
		})
	}

	t.Run("EVT-198 a server error that follows one run is given up on for that run only", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, func(_ int, req drainRequest) int {
			if holdsBad(req) {
				return http.StatusInternalServerError
			}
			return http.StatusOK
		})
		memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
		memory.feedRuns("proj-1", 20)
		counter := &drainCounter{Int64Counter: noop.Int64Counter{}}
		w := NewWorker(memory, newTestService(), time.Hour).WithEventsCounter(counter)

		for range 4 * failuresBeforeSplit {
			drainDue(t, w)
			memory.makeDue()
		}

		assert.Len(t, delivered(rec, func(_ int, req drainRequest) bool { return !holdsBad(req) }), 19)
		assert.Equal(t, int64(1), counter.counts["dead"])
		assert.Equal(t, int64(20), memory.cursor("drain-1").last)
	})

	t.Run("EVT-198 a run given up on is recorded before the cursor passes it", func(t *testing.T) {
		t.Parallel()
		_, srv := newDrainReceiver(t, func(_ int, req drainRequest) int {
			if holdsBad(req) {
				return http.StatusBadRequest
			}
			return http.StatusOK
		})
		memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
		memory.feedRuns("proj-1", 20)

		drainDue(t, NewWorker(memory, newTestService(), time.Hour))

		require.Len(t, memory.dead, 1)
		assert.Equal(t, []string{bad}, memory.dead[0].RunIDs)
		assert.Equal(t, domain.LogDrainDeadRefused, memory.dead[0].Reason)
		assert.Equal(t, http.StatusBadRequest, memory.dead[0].StatusCode)
		assert.Equal(t, int64(6), memory.dead[0].cursorThen, "the cursor had already passed the run when it was recorded")
	})

	t.Run("EVT-198 a long outage that answers only 500 gives runs up visibly", func(t *testing.T) {
		t.Parallel()
		_, srv := newDrainReceiver(t, func(int, drainRequest) int { return http.StatusInternalServerError })
		memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
		memory.feedRuns("proj-1", 4)
		w := NewWorker(memory, newTestService(), time.Hour)

		for range 12 * failuresBeforeSplit {
			drainDue(t, w)
			memory.makeDue()
		}

		require.Equal(t, int64(4), memory.cursor("drain-1").last, "the outage did not run through the feed")
		var recorded []string
		for _, d := range memory.dead {
			assert.Equal(t, domain.LogDrainDeadServerError, d.Reason)
			assert.Equal(t, http.StatusInternalServerError, d.StatusCode)
			recorded = append(recorded, d.RunIDs...)
		}
		assert.ElementsMatch(t, []string{"proj-1-run-0000", "proj-1-run-0001", "proj-1-run-0002", "proj-1-run-0003"}, recorded)
	})

	t.Run("EVT-198 a give-up that cannot be recorded keeps the cursor and is tried again", func(t *testing.T) {
		t.Parallel()
		_, srv := newDrainReceiver(t, func(_ int, req drainRequest) int {
			if holdsBad(req) {
				return http.StatusBadRequest
			}
			return http.StatusOK
		})
		memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
		memory.feedRuns("proj-1", 7)
		memory.fail["record"] = errors.New("audit chain busy")
		w := NewWorker(memory, newTestService(), time.Hour)

		for range 4 {
			drainDue(t, w)
			memory.makeDue()
		}
		assert.Equal(t, int64(6), memory.cursor("drain-1").last, "the cursor passed a run nobody was told about")
		assert.Empty(t, memory.dead)

		delete(memory.fail, "record")
		drainDue(t, w)
		require.Len(t, memory.dead, 1)
		assert.Equal(t, []string{bad}, memory.dead[0].RunIDs)
		assert.Equal(t, int64(7), memory.cursor("drain-1").last)
	})

	t.Run("EVT-198 a hanging endpoint holds back its own drain only", func(t *testing.T) {
		t.Parallel()
		release := make(chan struct{})
		hung := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(hung.Close)
		t.Cleanup(func() { close(release) })
		rec, fast := newDrainReceiver(t, nil)

		drains := make([]domain.LogDrain, 0, 4)
		drains = append(drains, testDrain("drain-hung", "proj-hung", hung.URL))
		for i := range 3 {
			drains = append(drains, testDrain(fmt.Sprintf("drain-%d", i), "proj-fast", fast.URL))
		}
		memory := newMemoryStore(drains...)
		memory.feedRuns("proj-hung", 1)
		memory.feedRuns("proj-fast", 1)
		w := NewWorker(memory, newTestService(), time.Millisecond)
		w.concurrency = 2
		w.grace = 10 * time.Millisecond
		startWorker(t, w)

		require.Eventually(t, func() bool { return len(rec.eventIDs()) == 3 }, 2*time.Second, time.Millisecond)
		memory.feedRun("proj-fast", "run-later", 1)
		require.Eventually(t, func() bool { return len(rec.eventIDs()) == 6 }, 2*time.Second, time.Millisecond)
		assert.Zero(t, memory.cursor("drain-hung").last)
	})
}

func TestEVT199_Shutdown(t *testing.T) {
	t.Parallel()

	hold := func(t *testing.T) (started <-chan struct{}, release chan struct{}, url string) {
		t.Helper()
		begun, done := make(chan struct{}), make(chan struct{})
		var once sync.Once
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			once.Do(func() { close(begun) })
			select {
			case <-done:
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(srv.Close)
		return begun, done, srv.URL
	}

	t.Run("EVT-199 stopping waits for the send in flight and records it", func(t *testing.T) {
		t.Parallel()
		started, release, url := hold(t)
		memory := newMemoryStore(testDrain("drain-1", "proj-1", url))
		memory.feedRuns("proj-1", 1)
		w := NewWorker(memory, newTestService(), time.Millisecond)
		var running conc.WaitGroup
		running.Go(func() { w.Run(context.Background()) })
		<-started

		var stopping conc.WaitGroup
		stopping.Go(w.Stop)
		time.AfterFunc(50*time.Millisecond, func() { close(release) })
		stopping.Wait()
		running.Wait()

		assert.Equal(t, int64(1), memory.cursor("drain-1").last)
	})

	t.Run("EVT-199 a send past the grace period is cut and its batch released", func(t *testing.T) {
		t.Parallel()
		started, release, url := hold(t)
		defer close(release)
		memory := newMemoryStore(testDrain("drain-1", "proj-1", url))
		memory.feedRuns("proj-1", 1)
		w := NewWorker(memory, newTestService(), time.Millisecond)
		w.grace = 20 * time.Millisecond
		ctx, cancel := context.WithCancel(context.Background())
		var running conc.WaitGroup
		running.Go(func() { w.Run(ctx) })
		<-started

		cancel()
		running.Wait()
		w.Stop()

		cursor := memory.cursor("drain-1")
		assert.Zero(t, cursor.last)
		assert.Empty(t, cursor.owner, "another node need not wait for the lease to expire")
		assert.Zero(t, cursor.failures, "the endpoint gave no answer to hold against it")
	})
}

func TestEVT195_AWakeSendsWithoutWaitingForThePoll(t *testing.T) {
	t.Parallel()
	t.Run("EVT-195 a wake sends a run fed while the worker was idle", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, nil)
		memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
		w := NewWorker(memory, newTestService(), time.Hour)
		startWorker(t, w)
		require.Eventually(t, func() bool {
			memory.mu.Lock()
			defer memory.mu.Unlock()
			return memory.looks > 0
		}, 2*time.Second, time.Millisecond)

		memory.feedRuns("proj-1", 1)
		w.Wake()
		w.Wake() // never blocks, however many commits arrive

		require.Eventually(t, func() bool { return len(rec.eventIDs()) == 1 }, 2*time.Second, time.Millisecond)
	})
}

func TestWorkerKeepsRunningThroughStoreErrors(t *testing.T) {
	t.Parallel()
	t.Run("EVT-196 a failed claim or sweep is logged and tried again", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, nil)
		memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
		memory.feedRuns("proj-1", 1)
		memory.fail["claim"] = errors.New("the database is away")
		memory.fail["sweep"] = errors.New("the database is away")
		w := NewWorker(memory, newTestService(), time.Millisecond)
		w.sweep(context.Background())
		startWorker(t, w)
		time.Sleep(10 * time.Millisecond)

		memory.mu.Lock()
		delete(memory.fail, "claim")
		delete(memory.fail, "sweep")
		memory.expired = 2
		memory.mu.Unlock()

		require.Eventually(t, func() bool { return len(rec.eventIDs()) == 1 }, 2*time.Second, time.Millisecond)
		w.sweep(context.Background())
	})

	t.Run("EVT-196 a worker without a store does nothing", func(t *testing.T) {
		t.Parallel()
		w := NewWorker(nil, newTestService(), time.Millisecond)
		w.sweep(context.Background())
		startWorker(t, w)
	})
}

func TestRetryDelay(t *testing.T) {
	t.Parallel()
	for failures, want := range map[int]time.Duration{
		0: time.Second, 1: time.Second, 2: 2 * time.Second, 9: 256 * time.Second, 10: retryCap, 1 << 30: retryCap,
	} {
		t.Run(fmt.Sprintf("EVT-196 after %d failures", failures), func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, want, retryDelay(failures))
		})
	}
}
