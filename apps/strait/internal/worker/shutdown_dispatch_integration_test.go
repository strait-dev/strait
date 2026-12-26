//go:build integration

package worker_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/store"
	"strait/internal/testutil"
)

// shutdownEndpoint records every call by run and holds each one open until
// released, so a test decides what is in flight when the shutdown begins.
type shutdownEndpoint struct {
	srv *httptest.Server

	mu       sync.Mutex
	calls    map[string]int
	arrivals chan string
	release  chan struct{}
	// releaseOne lets one held call finish.
	releaseOne chan struct{}
}

func newShutdownEndpoint(t *testing.T) *shutdownEndpoint {
	t.Helper()
	e := &shutdownEndpoint{
		calls:    map[string]int{},
		arrivals: make(chan string, 256),
		release:  make(chan struct{}),

		releaseOne: make(chan struct{}),
	}
	e.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		runID := publicid.UUID(r.Header.Get("X-Run-ID"))
		e.mu.Lock()
		e.calls[runID]++
		e.mu.Unlock()
		e.arrivals <- runID
		select {
		case <-e.release:
			w.WriteHeader(http.StatusOK)
		case <-e.releaseOne:
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(e.srv.Close)
	return e
}

func (e *shutdownEndpoint) callsFor(runID string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls[runID]
}

func (e *shutdownEndpoint) total() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, c := range e.calls {
		n += c
	}
	return n
}

// waitForArrivals collects n distinct runs that reached the endpoint.
func (e *shutdownEndpoint) waitForArrivals(t *testing.T, n int) []string {
	t.Helper()
	seen := map[string]struct{}{}
	var runs []string
	deadline := time.After(20 * time.Second)
	for len(runs) < n {
		select {
		case id := <-e.arrivals:
			if _, dup := seen[id]; !dup {
				seen[id] = struct{}{}
				runs = append(runs, id)
			}
		case <-deadline:
			require.FailNowf(t, "calls did not arrive", "got %d of %d", len(runs), n)
		}
	}
	return runs
}

// DUR-306: a shutdown that begins while runs are being dispatched loses no run
// and never lets two executors own one: what was in flight finishes where it
// started, what was not yet claimed waits for the next executor, and no run is
// called twice.
func TestIntegration_DUR306_ShutdownMidDispatch(t *testing.T) {
	const (
		runCount    = 12
		concurrency = 4
	)

	t.Run("DUR-306 the drain finishes what is in flight, claims nothing new, and the next executor takes the rest", func(t *testing.T) {
		ctx := context.Background()
		env := mustEnv(t)
		mustCleanEnv(t, ctx)
		endpoint := newShutdownEndpoint(t)
		st := store.New(env.DB.Pool)
		q := newWorkerQueue(t, env)
		job := mustCreateJob(t, ctx, st, testutil.ID("project-dur306-drain"), endpoint.srv.URL)
		runIDs := enqueueHTTPRuns(t, ctx, q, job, runCount)
		require.NoError(t, q.ForceTick(ctx, "http"))

		wakeA := make(chan struct{}, 1)
		execA := newExecutorWithQueue(t, env, q, wakeA, concurrency, endpoint.srv.Client(), 50*time.Millisecond, concurrency)
		runCtx, signal := context.WithCancel(ctx)
		defer signal()
		runDone := make(chan struct{})
		go func() {
			defer close(runDone)
			execA.Run(runCtx)
		}()
		wakeA <- struct{}{}

		inFlight := endpoint.waitForArrivals(t, concurrency)

		// SIGTERM: the signal context ends, then the drain waits for the pool.
		signal()
		drainCtx, drainCancel := context.WithTimeout(ctx, 20*time.Second)
		defer drainCancel()
		type drained struct{ poolErr, err error }
		drainDone := make(chan drained, 1)
		go func() {
			poolErr, err := execA.Drain(drainCtx)
			drainDone <- drained{poolErr, err}
		}()

		select {
		case <-drainDone:
			require.FailNow(t, "the drain returned while calls were still in flight")
		case <-time.After(300 * time.Millisecond):
		}

		// One call finishes, which frees a slot a poll would fill: the drain must
		// not claim another run into it.
		endpoint.releaseOne <- struct{}{}
		require.Eventually(t, func() bool {
			done := 0
			for _, id := range inFlight {
				if got, err := st.GetRun(ctx, id); err == nil && got.Status == domain.RunStateCompleted {
					done++
				}
			}
			return done == 1
		}, 10*time.Second, 25*time.Millisecond, "the released call completes its run")
		time.Sleep(500 * time.Millisecond)
		assert.Equal(t, concurrency, endpoint.total(), "no run is claimed after the signal, even into a freed slot")

		close(endpoint.release)
		select {
		case got := <-drainDone:
			require.NoError(t, got.poolErr)
			require.NoError(t, got.err)
		case <-time.After(20 * time.Second):
			require.FailNow(t, "the drain did not return after the calls finished")
		}
		<-runDone

		for _, id := range inFlight {
			got, err := st.GetRun(ctx, id)
			require.NoError(t, err)
			assert.Equal(t, domain.RunStateCompleted, got.Status, "a run in flight at the signal is finished by the drain")
		}
		assert.Equal(t, concurrency, endpoint.total(), "the runs not claimed at the signal were not called")

		// The next executor takes the rest; nothing was lost.
		execB := newExecutorWithQueue(t, env, q, make(chan struct{}, 1), concurrency, endpoint.srv.Client(), 50*time.Millisecond, concurrency)
		successorCtx, stopSuccessor := context.WithCancel(ctx)
		successorDone := make(chan struct{})
		go func() {
			defer close(successorDone)
			execB.Run(successorCtx)
		}()
		waitForRunsCompleted(t, ctx, st, runIDs, 30*time.Second)
		stopSuccessor()
		<-successorDone

		for _, id := range runIDs {
			assert.Equal(t, 1, endpoint.callsFor(id), "run %s is called exactly once", id)
		}
	})

	t.Run("DUR-306 runs still in flight when the drain deadline passes are not claimed by the next executor", func(t *testing.T) {
		ctx := context.Background()
		env := mustEnv(t)
		mustCleanEnv(t, ctx)
		endpoint := newShutdownEndpoint(t)
		st := store.New(env.DB.Pool)
		q := newWorkerQueue(t, env)
		job := mustCreateJob(t, ctx, st, testutil.ID("project-dur306-deadline"), endpoint.srv.URL)
		runIDs := enqueueHTTPRuns(t, ctx, q, job, runCount)
		require.NoError(t, q.ForceTick(ctx, "http"))

		wakeA := make(chan struct{}, 1)
		execA := newExecutorWithQueue(t, env, q, wakeA, concurrency, endpoint.srv.Client(), 50*time.Millisecond, concurrency)
		runCtx, signal := context.WithCancel(ctx)
		defer signal()
		runDone := make(chan struct{})
		go func() {
			defer close(runDone)
			execA.Run(runCtx)
		}()
		wakeA <- struct{}{}

		inFlight := endpoint.waitForArrivals(t, concurrency)

		signal()
		drainCtx, drainCancel := context.WithTimeout(ctx, 400*time.Millisecond)
		defer drainCancel()
		poolErr, _ := execA.Drain(drainCtx)
		require.Error(t, poolErr, "the calls are held past the drain deadline")
		<-runDone

		// A second executor starts while the first one's calls are still open.
		execB := newExecutorWithQueue(t, env, q, make(chan struct{}, 1), concurrency, endpoint.srv.Client(), 50*time.Millisecond, concurrency)
		successorCtx, stopSuccessor := context.WithCancel(ctx)
		successorDone := make(chan struct{})
		go func() {
			defer close(successorDone)
			execB.Run(successorCtx)
		}()
		// Calls from the successor come only for runs the first executor never claimed.
		got := endpoint.waitForArrivals(t, concurrency)
		inFlightSet := map[string]struct{}{}
		for _, id := range inFlight {
			inFlightSet[id] = struct{}{}
		}
		for _, id := range got {
			if _, claimed := inFlightSet[id]; claimed {
				continue
			}
			assert.Equal(t, 1, endpoint.callsFor(id))
		}
		for _, id := range inFlight {
			assert.Equal(t, 1, endpoint.callsFor(id), "run %s, owned by the first executor, is not called again", id)
		}

		close(endpoint.release)
		waitForRunsCompleted(t, ctx, st, runIDs, 30*time.Second)
		stopSuccessor()
		<-successorDone
		for _, id := range runIDs {
			assert.Equal(t, 1, endpoint.callsFor(id), "run %s ends with exactly one call", id)
		}
	})
}
