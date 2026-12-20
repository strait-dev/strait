package rest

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

	"strait/internal/config"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// newTestGate builds a gate over a pool of max connections. Thresholds are the
// share of the pool a class may occupy, so max=10 with 0.5 gives five slots.
func newTestGate(maxConns int32, read, write float64, maxWait time.Duration) *dbAdmissionGate {
	return newDBAdmissionGate(dbAdmissionConfig{
		Stats: func() PoolBackpressureStats {
			return PoolBackpressureStats{MaxConns: maxConns}
		},
		ReadThreshold:  read,
		WriteThreshold: write,
		MaxWait:        maxWait,
	})
}

func mustAcquire(t *testing.T, g *dbAdmissionGate, class dbAdmissionClass) *dbAdmissionTicket {
	t.Helper()
	ticket, verdict := g.acquire(context.Background(), class)
	require.True(t, verdict.Admitted, "reason=%q", verdict.Reason)
	return ticket
}

func queued(g *dbAdmissionGate, class dbAdmissionClass) int {
	lane := &g.lanes[class]
	lane.mu.Lock()
	defer lane.mu.Unlock()
	return len(lane.queue)
}

func TestDBAdmissionGate(t *testing.T) {
	t.Parallel()

	t.Run("REST-115 a request that finds the pool full waits for a slot and is admitted when one frees", func(t *testing.T) {
		t.Parallel()

		g := newTestGate(10, 0.5, 0.5, 2*time.Second)
		held := make([]*dbAdmissionTicket, 0, 5)
		for range 5 {
			held = append(held, mustAcquire(t, g, dbAdmissionWrite))
		}

		type result struct {
			ticket  *dbAdmissionTicket
			verdict dbAdmissionVerdict
		}
		got := make(chan result, 1)
		go func() {
			ticket, verdict := g.acquire(context.Background(), dbAdmissionWrite)
			got <- result{ticket, verdict}
		}()
		require.Eventually(t, func() bool { return queued(g, dbAdmissionWrite) == 1 }, time.Second, time.Millisecond)

		held[0].Release()

		select {
		case res := <-got:
			assert.True(t, res.verdict.Admitted)
			assert.Positive(t, res.verdict.Waited)
			res.ticket.Release()
		case <-time.After(time.Second):
			require.Fail(t, "the waiting request was not admitted after a slot freed")
		}
	})

	t.Run("REST-115 a request that waits longer than the bound is shed as occupancy", func(t *testing.T) {
		t.Parallel()

		// On the fake clock of a bubble, so a slow machine does not count as a long wait.
		synctest.Test(t, func(t *testing.T) {
			const bound = 40 * time.Millisecond
			g := newTestGate(10, 0.5, 0.5, bound)
			for range 5 {
				mustAcquire(t, g, dbAdmissionWrite)
			}

			start := time.Now()
			ticket, verdict := g.acquire(context.Background(), dbAdmissionWrite)

			assert.Nil(t, ticket)
			assert.False(t, verdict.Admitted)
			assert.Equal(t, dbBackpressureReasonOccupancy, verdict.Reason)
			assert.Equal(t, bound, time.Since(start), "the request waited out the bound before it was shed, and no longer")
			assert.Zero(t, queued(g, dbAdmissionWrite), "a shed request leaves the queue")
		})
	})

	t.Run("REST-115 a zero wait sheds a full pool at once", func(t *testing.T) {
		t.Parallel()

		g := newTestGate(10, 0.5, 0.5, 0)
		for range 5 {
			mustAcquire(t, g, dbAdmissionWrite)
		}

		_, verdict := g.acquire(context.Background(), dbAdmissionWrite)

		assert.False(t, verdict.Admitted)
		assert.Equal(t, dbBackpressureReasonOccupancy, verdict.Reason)
		assert.Zero(t, verdict.Waited, "it never stood in line")
	})

	t.Run("REST-115 reads and writes are limited apart", func(t *testing.T) {
		t.Parallel()

		g := newTestGate(10, 0.3, 0.8, 0)
		for range 8 {
			mustAcquire(t, g, dbAdmissionWrite)
		}
		_, writeVerdict := g.acquire(context.Background(), dbAdmissionWrite)
		assert.False(t, writeVerdict.Admitted, "the ninth write is over the write limit of 8")

		for range 3 {
			mustAcquire(t, g, dbAdmissionRead)
		}
		_, readVerdict := g.acquire(context.Background(), dbAdmissionRead)
		assert.False(t, readVerdict.Admitted, "the fourth read is over the read limit of 3")
	})

	t.Run("REST-481 a request that finds no line waits, however slow the last one was", func(t *testing.T) {
		t.Parallel()

		var acquired atomic.Int32
		g := newDBAdmissionGate(dbAdmissionConfig{
			Stats: func() PoolBackpressureStats {
				return PoolBackpressureStats{MaxConns: 10, AcquiredConns: acquired.Load()}
			},
			ReadThreshold: 0.5, WriteThreshold: 0.5, MaxWait: 2 * time.Second,
		})
		// One cold request held its slot for a minute, so the estimate says the next would wait 12 s.
		g.lanes[dbAdmissionWrite].service = time.Minute
		acquired.Store(6)
		wg := tasks.New(t)
		wg.Go(func() {
			ticket, verdict := g.acquire(context.Background(), dbAdmissionWrite)
			assert.True(t, verdict.Admitted, "reason=%q", verdict.Reason)
			ticket.Release()
		})
		require.Eventually(t, func() bool { return queued(g, dbAdmissionWrite) == 1 }, time.Second, time.Millisecond)

		_, verdict := g.acquire(context.Background(), dbAdmissionWrite)
		assert.False(t, verdict.Admitted)
		assert.Equal(t, dbBackpressureReasonQueueDepth, verdict.Reason, "behind a line the estimate still sheds")

		// Work that never passes the gate gives its connections back, and the line moves.
		acquired.Store(0)
		wg.Wait()
	})

	t.Run("REST-115 a full write lane does not hold back a read", func(t *testing.T) {
		t.Parallel()

		g := newTestGate(10, 0.5, 0.5, 0)
		for range 5 {
			mustAcquire(t, g, dbAdmissionWrite)
		}

		ticket, verdict := g.acquire(context.Background(), dbAdmissionRead)

		assert.True(t, verdict.Admitted)
		ticket.Release()
	})

	t.Run("REST-115 requests are admitted in the order they arrived", func(t *testing.T) {
		t.Parallel()

		g := newTestGate(1, 1, 1, 2*time.Second)
		holder := mustAcquire(t, g, dbAdmissionWrite)

		type admitted struct {
			id     int
			ticket *dbAdmissionTicket
		}
		got := make(chan admitted, 3)
		for i := range 3 {
			go func() {
				ticket, verdict := g.acquire(context.Background(), dbAdmissionWrite)
				if verdict.Admitted {
					got <- admitted{i, ticket}
				}
			}()
			require.Eventually(t, func() bool { return queued(g, dbAdmissionWrite) == i+1 }, time.Second, time.Millisecond)
		}

		// One slot: each release admits exactly the request at the front.
		holder.Release()
		for want := range 3 {
			select {
			case next := <-got:
				assert.Equal(t, want, next.id)
				next.ticket.Release()
			case <-time.After(time.Second):
				require.Failf(t, "no request admitted", "waiting for request %d", want)
			}
		}
	})

	t.Run("REST-115 more requests than slots never run at once", func(t *testing.T) {
		t.Parallel()

		g := newTestGate(8, 0.5, 0.5, 5*time.Second)
		var running, peak atomic.Int32
		var wg sync.WaitGroup
		for range 200 {
			wg.Go(func() {
				ticket, verdict := g.acquire(context.Background(), dbAdmissionWrite)
				if !verdict.Admitted {
					return
				}
				now := running.Add(1)
				for {
					seen := peak.Load()
					if now <= seen || peak.CompareAndSwap(seen, now) {
						break
					}
				}
				time.Sleep(200 * time.Microsecond)
				running.Add(-1)
				ticket.Release()
			})
		}
		wg.Wait()

		assert.LessOrEqual(t, peak.Load(), int32(4), "at most four slots of an eight connection pool at 0.5")
		assert.Positive(t, peak.Load())
		assert.Zero(t, g.lanes[dbAdmissionWrite].inflight, "every slot is back")
	})

	t.Run("REST-115 a canceled request leaves the queue and holds no slot", func(t *testing.T) {
		t.Parallel()

		g := newTestGate(2, 1, 1, 5*time.Second)
		mustAcquire(t, g, dbAdmissionWrite)
		mustAcquire(t, g, dbAdmissionWrite)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan dbAdmissionVerdict, 1)
		go func() {
			_, verdict := g.acquire(ctx, dbAdmissionWrite)
			done <- verdict
		}()
		require.Eventually(t, func() bool { return queued(g, dbAdmissionWrite) == 1 }, time.Second, time.Millisecond)
		cancel()

		select {
		case verdict := <-done:
			assert.False(t, verdict.Admitted)
			assert.Equal(t, dbBackpressureReasonCanceled, verdict.Reason)
		case <-time.After(time.Second):
			require.Fail(t, "a canceled request kept waiting")
		}
		assert.Zero(t, queued(g, dbAdmissionWrite))
		assert.Equal(t, 2, g.lanes[dbAdmissionWrite].inflight)
	})

	t.Run("REST-115 releasing a slot twice frees it once", func(t *testing.T) {
		t.Parallel()

		g := newTestGate(10, 0.5, 0.5, 0)
		ticket := mustAcquire(t, g, dbAdmissionWrite)
		other := mustAcquire(t, g, dbAdmissionWrite)

		ticket.Release()
		ticket.Release()

		assert.Equal(t, 1, g.lanes[dbAdmissionWrite].inflight)
		other.Release()
		assert.Zero(t, g.lanes[dbAdmissionWrite].inflight)
	})

	t.Run("REST-115 a queue that cannot drain within the wait is shed at once with a longer Retry-After", func(t *testing.T) {
		t.Parallel()

		g := newTestGate(4, 0.5, 0.5, 75*time.Millisecond)
		mustAcquire(t, g, dbAdmissionWrite)
		mustAcquire(t, g, dbAdmissionWrite)
		lane := &g.lanes[dbAdmissionWrite]
		lane.mu.Lock()
		lane.service = 2 * time.Second
		for range 3 {
			lane.queue = append(lane.queue, &dbAdmissionWaiter{granted: make(chan struct{})})
		}
		lane.mu.Unlock()

		start := time.Now()
		_, verdict := g.acquire(context.Background(), dbAdmissionWrite)

		assert.False(t, verdict.Admitted)
		assert.Equal(t, dbBackpressureReasonQueueDepth, verdict.Reason)
		assert.Less(t, time.Since(start), 20*time.Millisecond, "a request that cannot be served in time is not made to wait")
		assert.Equal(t, 4, verdict.RetryAfterSeconds, "(3 queued + this one) x 2s service over 2 slots")
		assert.Equal(t, 3, verdict.QueueDepth)
	})

	t.Run("REST-115 a line of 32 requests per slot is shed at once before any service time is known", func(t *testing.T) {
		t.Parallel()

		g := newTestGate(4, 0.5, 0.5, 5*time.Second)
		mustAcquire(t, g, dbAdmissionWrite)
		mustAcquire(t, g, dbAdmissionWrite)
		lane := &g.lanes[dbAdmissionWrite]
		lane.mu.Lock()
		for range 2 * dbAdmissionMaxQueuePerSlot {
			lane.queue = append(lane.queue, &dbAdmissionWaiter{granted: make(chan struct{})})
		}
		lane.mu.Unlock()

		start := time.Now()
		_, verdict := g.acquire(context.Background(), dbAdmissionWrite)

		assert.False(t, verdict.Admitted)
		assert.Equal(t, dbBackpressureReasonQueueDepth, verdict.Reason)
		assert.Less(t, time.Since(start), 20*time.Millisecond)
	})

	t.Run("REST-115 Retry-After is one second while the queue drains quickly", func(t *testing.T) {
		t.Parallel()

		g := newTestGate(4, 0.5, 0.5, 30*time.Millisecond)
		mustAcquire(t, g, dbAdmissionWrite)
		mustAcquire(t, g, dbAdmissionWrite)
		g.lanes[dbAdmissionWrite].service = time.Millisecond

		_, verdict := g.acquire(context.Background(), dbAdmissionWrite)

		assert.False(t, verdict.Admitted)
		assert.Equal(t, 1, verdict.RetryAfterSeconds)
	})

	t.Run("REST-115 Retry-After never passes the cap", func(t *testing.T) {
		t.Parallel()

		g := newTestGate(4, 0.5, 0.5, 30*time.Millisecond)
		mustAcquire(t, g, dbAdmissionWrite)
		mustAcquire(t, g, dbAdmissionWrite)
		g.lanes[dbAdmissionWrite].service = time.Hour

		_, verdict := g.acquire(context.Background(), dbAdmissionWrite)

		assert.Equal(t, dbAdmissionMaxRetryAfterSeconds, verdict.RetryAfterSeconds)
	})

	t.Run("REST-115 a pool without a known size admits everything", func(t *testing.T) {
		t.Parallel()

		g := newDBAdmissionGate(dbAdmissionConfig{
			Stats:          func() PoolBackpressureStats { return PoolBackpressureStats{} },
			ReadThreshold:  0.5,
			WriteThreshold: 0.5,
			MaxWait:        time.Second,
		})

		for range 50 {
			_, verdict := g.acquire(context.Background(), dbAdmissionWrite)
			assert.True(t, verdict.Admitted)
		}
	})

	t.Run("REST-115 connections held outside the gate count against the limit", func(t *testing.T) {
		t.Parallel()

		var acquired atomic.Int32
		g := newDBAdmissionGate(dbAdmissionConfig{
			Stats: func() PoolBackpressureStats {
				return PoolBackpressureStats{MaxConns: 10, AcquiredConns: acquired.Load()}
			},
			ReadThreshold:  0.5,
			WriteThreshold: 0.5,
			MaxWait:        2 * time.Second,
		})
		acquired.Store(9)

		done := make(chan dbAdmissionVerdict, 1)
		go func() {
			ticket, verdict := g.acquire(context.Background(), dbAdmissionWrite)
			if ticket != nil {
				ticket.Release()
			}
			done <- verdict
		}()
		require.Eventually(t, func() bool { return queued(g, dbAdmissionWrite) == 1 }, time.Second, time.Millisecond)

		acquired.Store(1)

		select {
		case verdict := <-done:
			assert.True(t, verdict.Admitted, "the queue notices the pool cleared without a release")
		case <-time.After(time.Second):
			require.Fail(t, "the waiting request was never admitted")
		}
	})
}

func TestDBAdmissionClassOf(t *testing.T) {
	t.Parallel()

	cases := map[string]dbAdmissionClass{
		http.MethodGet:     dbAdmissionRead,
		http.MethodHead:    dbAdmissionRead,
		http.MethodOptions: dbAdmissionRead,
		http.MethodPost:    dbAdmissionWrite,
		http.MethodPut:     dbAdmissionWrite,
		http.MethodPatch:   dbAdmissionWrite,
		http.MethodDelete:  dbAdmissionWrite,
	}
	for method, want := range cases {
		t.Run("REST-115 "+method+" is a "+want.String(), func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, want, dbAdmissionClassOf(httptest.NewRequestWithContext(t.Context(), method, "/v2/jobs", nil)))
		})
	}
}

//nolint:gocritic // Each test hands the builder its own copy of the settings.
func newGateServer(t *testing.T, ps PoolStatter, cfg config.Config) *Server {
	t.Helper()
	shares := newPoolShares(&cfg)
	return &Server{config: &cfg, dbGates: poolGates{api: &poolGate{pool: store.PoolAPI, admission: newDBAdmissionGate(dbAdmissionConfig{
		Stats:          func() PoolBackpressureStats { return poolBackpressureStats(ps) },
		ReadThreshold:  shares.read,
		WriteThreshold: shares.write,
		MaxWait:        cfg.DBBackpressureMaxWait,
	})}}}
}

func TestDBBackpressureMiddlewareGate(t *testing.T) {
	t.Parallel()

	t.Run("REST-115 a request that waits for a slot is served, not shed", func(t *testing.T) {
		t.Parallel()

		ps := newMockPoolStatter(0, 4)
		srv := newGateServer(t, ps, config.Config{
			DBBackpressureOccupancyThreshold:     0.5,
			DBBackpressureReadOccupancyThreshold: 0.5,
			DBBackpressureMaxWait:                2 * time.Second,
		})
		release := make(chan struct{})
		entered := make(chan struct{}, 4)
		handler := srv.dbBackpressure(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			entered <- struct{}{}
			<-release
			w.WriteHeader(http.StatusNoContent)
		}))

		var wg sync.WaitGroup
		codes := make(chan int, 3)
		for range 3 {
			wg.Go(func() {
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs/j/trigger", nil))
				codes <- w.Code
			})
		}
		<-entered
		<-entered
		select {
		case <-entered:
			require.Fail(t, "the third request ran while two slots were held")
		case <-time.After(50 * time.Millisecond):
		}
		close(release)
		wg.Wait()
		close(codes)

		for code := range codes {
			assert.Equal(t, http.StatusNoContent, code)
		}
	})

	t.Run("REST-115 a slot is given back when the response starts so a stream does not hold it", func(t *testing.T) {
		t.Parallel()

		ps := newMockPoolStatter(0, 2)
		srv := newGateServer(t, ps, config.Config{
			DBBackpressureOccupancyThreshold:     0.5,
			DBBackpressureReadOccupancyThreshold: 0.5,
		})
		stop := make(chan struct{})
		t.Cleanup(func() { close(stop) })
		entered := make(chan struct{}, 3)
		handler := srv.dbBackpressure(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			if flusher, ok := w.(http.Flusher); assert.True(t, ok) {
				flusher.Flush()
			}
			entered <- struct{}{}
			<-stop
		}))

		// One slot and no wait: a second stream is admitted only because the
		// first gave its slot back when its response began.
		for i := range 3 {
			go handler.ServeHTTP(&flushRecorder{ResponseRecorder: httptest.NewRecorder()},
				httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/runs/r/stream", nil))
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				require.Failf(t, "stream was shed", "stream %d never reached its handler", i+1)
			}
		}
	})

	t.Run("REST-115 a shed answer carries Retry-After from the queue and the class", func(t *testing.T) {
		t.Parallel()

		ps := newMockPoolStatter(0, 4)
		srv := newGateServer(t, ps, config.Config{
			DBBackpressureOccupancyThreshold:     0.5,
			DBBackpressureReadOccupancyThreshold: 0.5,
			DBBackpressureMaxWait:                20 * time.Millisecond,
		})
		lane := &srv.dbGates.api.admission.lanes[dbAdmissionWrite]
		lane.mu.Lock()
		lane.inflight = 2
		lane.service = 5 * time.Second
		lane.mu.Unlock()
		handler := srv.dbBackpressure(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			assert.Fail(t, "a shed request reached the handler")
		}))

		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs/j/trigger", nil))

		require.Equal(t, http.StatusTooManyRequests, w.Code)
		assert.Equal(t, "3", w.Header().Get("Retry-After"), "one request x 5s service over 2 slots is 2.5s, rounded up")
		assert.Contains(t, w.Body.String(), "retry_after_seconds=3")
	})

	t.Run("REST-115 the acquire wait signal still sheds before any wait", func(t *testing.T) {
		t.Parallel()

		ps := newMockPoolStatter(0, 100)
		srv := newGateServer(t, ps, config.Config{DBBackpressureMaxWait: 2 * time.Second})
		srv.dbGates.api.sampler = newPoolBackpressureSampler(ps, time.Second, 50*time.Millisecond)
		ps.emptyAcquire.Store(10)
		ps.emptyAcquireWait.Store(int64(time.Second))
		srv.dbGates.api.sampler.sampleOnce()
		handler := srv.dbBackpressure(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			assert.Fail(t, "a shed request reached the handler")
		}))

		start := time.Now()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil))

		assert.Equal(t, http.StatusTooManyRequests, w.Code)
		assert.Less(t, time.Since(start), 100*time.Millisecond)
	})
}

type flushRecorder struct{ *httptest.ResponseRecorder }

func (f *flushRecorder) Flush() { f.ResponseRecorder.Flush() }
