package logdrain

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

// drainReceiver records every request a drain endpoint gets.
type drainReceiver struct {
	mu       sync.Mutex
	requests []drainRequest
	respond  func(call int, req drainRequest) int
}

type drainRequest struct {
	token  string
	header http.Header
	events []domain.RunEvent
}

func newDrainReceiver(t *testing.T, respond func(call int, req drainRequest) int) (*drainReceiver, *httptest.Server) {
	t.Helper()
	rec := &drainReceiver{respond: respond}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var events []domain.RunEvent
		_ = json.Unmarshal(body, &events)
		req := drainRequest{token: r.Header.Get(drainDedupeHeader), header: r.Header.Clone(), events: events}
		rec.mu.Lock()
		rec.requests = append(rec.requests, req)
		call := len(rec.requests)
		rec.mu.Unlock()
		status := http.StatusOK
		if rec.respond != nil {
			status = rec.respond(call, req)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return rec, srv
}

func (r *drainReceiver) snapshot() []drainRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]drainRequest(nil), r.requests...)
}

// eventIDs returns every event ID received, in order, across all requests.
func (r *drainReceiver) eventIDs() []string {
	var ids []string
	for _, req := range r.snapshot() {
		for _, e := range req.events {
			ids = append(ids, e.ID)
		}
	}
	return ids
}

func drainRuns(n int, base time.Time) ([]domain.JobRun, map[string][]domain.RunEvent) {
	runs := make([]domain.JobRun, 0, n)
	events := make(map[string][]domain.RunEvent, n)
	for i := range n {
		finished := base.Add(time.Duration(i) * time.Second)
		id := fmt.Sprintf("run-%04d", i)
		runs = append(runs, domain.JobRun{ID: id, ProjectID: "proj-1", FinishedAt: &finished, Status: domain.RunStateCompleted})
		events[id] = []domain.RunEvent{{ID: "evt-" + id, RunID: id, Message: "done", CreatedAt: base}}
	}
	return runs, events
}

func drainEventsForOneRun(n int, base time.Time) []domain.RunEvent {
	events := make([]domain.RunEvent, 0, n)
	for i := range n {
		events = append(events, domain.RunEvent{
			ID:        fmt.Sprintf("evt-%05d", i),
			RunID:     "run-big",
			Message:   "line",
			CreatedAt: base.Add(time.Duration(i) * time.Millisecond),
		})
	}
	return events
}

func newDrainStore(srvURL string, runs map[string][]domain.JobRun, events map[string][]domain.RunEvent) *mockDrainStore {
	return &mockDrainStore{
		enabledDrains: []domain.LogDrain{{ID: "drain-1", ProjectID: "proj-1", EndpointURL: srvURL, Enabled: true}},
		finishedRuns:  runs,
		events:        events,
	}
}

func TestEVT195_PagingCoversEveryRunAndEventOnce(t *testing.T) {
	t.Parallel()
	base := time.Now().Add(-time.Hour)

	for _, runCount := range []int{99, 100, 101, 250} {
		t.Run(fmt.Sprintf("EVT-195 %d runs are each delivered once across pages of %d", runCount, defaultBatchSize), func(t *testing.T) {
			t.Parallel()
			rec, srv := newDrainReceiver(t, nil)
			runs, events := drainRuns(runCount, base)
			w := NewWorker(newDrainStore(srv.URL, map[string][]domain.JobRun{"proj-1": runs}, events), NewService(), time.Hour)

			w.tick(context.Background())

			ids := rec.eventIDs()
			require.Len(t, ids, runCount)
			for i, id := range ids {
				assert.Equal(t, fmt.Sprintf("evt-run-%04d", i), id, "runs are delivered in finish order with no repeat")
			}

			w.mu.Lock()
			cp := w.checkpoints["drain-1"]
			w.mu.Unlock()
			assert.Equal(t, fmt.Sprintf("run-%04d", runCount-1), cp.RunID)

			w.tick(context.Background())
			assert.Len(t, rec.eventIDs(), runCount, "a second pass has nothing new to send")
		})
	}

	for _, eventCount := range []int{999, 1000, 1001, 2500} {
		t.Run(fmt.Sprintf("EVT-195 %d events of one run are paged by %d and sent once", eventCount, defaultEventLimit), func(t *testing.T) {
			t.Parallel()
			rec, srv := newDrainReceiver(t, nil)
			finished := base
			runs := map[string][]domain.JobRun{"proj-1": {{ID: "run-big", ProjectID: "proj-1", FinishedAt: &finished, Status: domain.RunStateCompleted}}}
			events := map[string][]domain.RunEvent{"run-big": drainEventsForOneRun(eventCount, base)}
			w := NewWorker(newDrainStore(srv.URL, runs, events), NewService(), time.Hour)

			w.tick(context.Background())

			ids := rec.eventIDs()
			require.Len(t, ids, eventCount)
			for i, id := range ids {
				require.Equal(t, fmt.Sprintf("evt-%05d", i), id)
			}
			assert.Len(t, rec.snapshot(), 1, "one run is one delivery however many pages it took to read")
		})
	}

	t.Run("EVT-195 a full page whose first run keeps failing still walks to the end", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, func(call int, _ drainRequest) int {
			if call == 1 {
				return http.StatusInternalServerError
			}
			return http.StatusOK
		})
		runs, events := drainRuns(defaultBatchSize+5, base)
		w := NewWorker(newDrainStore(srv.URL, map[string][]domain.JobRun{"proj-1": runs}, events), NewService(), time.Hour)

		done := make(chan struct{})
		go func() {
			w.tick(context.Background())
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			require.Fail(t, "the pass must not loop on a page whose first run failed")
		}
		assert.Len(t, rec.eventIDs(), defaultBatchSize+5, "every run is attempted once, the failed one included")
	})
}

func TestEVT196_ServerErrorThenSuccessLosesNothingAndRepeatsNothing(t *testing.T) {
	t.Parallel()
	base := time.Now().Add(-time.Hour)

	t.Run("EVT-196 an in-call retry sends the same dedupe token and delivers", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, func(call int, _ drainRequest) int {
			if call == 1 {
				return http.StatusInternalServerError
			}
			return http.StatusOK
		})
		var slept []time.Duration
		svc := NewService().WithRetryBackoff(250*time.Millisecond, time.Second)
		svc.sleep = func(_ context.Context, d time.Duration) error {
			slept = append(slept, d)
			return nil
		}
		drain := &domain.LogDrain{ID: "drain-1", EndpointURL: srv.URL}
		events := []domain.RunEvent{{ID: "evt-1", RunID: "run-1"}, {ID: "evt-2", RunID: "run-1"}}

		require.NoError(t, svc.DrainRunEvents(context.Background(), drain, events))

		reqs := rec.snapshot()
		require.Len(t, reqs, 2)
		assert.NotEmpty(t, reqs[0].token)
		assert.Equal(t, reqs[0].token, reqs[1].token, "the retry is recognizable as the same batch")
		assert.Equal(t, []time.Duration{250 * time.Millisecond}, slept, "one backoff before the retry")
	})

	t.Run("EVT-196 the token differs for another batch and another drain", func(t *testing.T) {
		t.Parallel()
		a := drainDedupeToken("drain-1", []domain.RunEvent{{ID: "evt-1"}, {ID: "evt-2"}})
		assert.Equal(t, a, drainDedupeToken("drain-1", []domain.RunEvent{{ID: "evt-1"}, {ID: "evt-2"}}))
		assert.NotEqual(t, a, drainDedupeToken("drain-1", []domain.RunEvent{{ID: "evt-1"}}))
		assert.NotEqual(t, a, drainDedupeToken("drain-2", []domain.RunEvent{{ID: "evt-1"}, {ID: "evt-2"}}))
		assert.NotEqual(t, a, drainDedupeToken("drain-1", []domain.RunEvent{{ID: "evt-2"}, {ID: "evt-1"}}))
	})

	t.Run("EVT-196 a drain auth header cannot replace the dedupe token", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, nil)
		drain := &domain.LogDrain{
			ID: "drain-1", EndpointURL: srv.URL, AuthType: "header",
			AuthConfig: map[string]string{drainDedupeHeader: "forged"},
		}
		require.NoError(t, NewService().DrainRunEvents(context.Background(), drain, []domain.RunEvent{{ID: "evt-1"}}))
		reqs := rec.snapshot()
		require.Len(t, reqs, 1)
		assert.NotEqual(t, "forged", reqs[0].token)
		assert.Equal(t, drainDedupeToken("drain-1", []domain.RunEvent{{ID: "evt-1"}}), reqs[0].token)
	})

	t.Run("EVT-196 retries stop at the end of the backoff list", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, func(int, drainRequest) int { return http.StatusBadGateway })
		svc := NewService().WithRetryBackoff(time.Millisecond, time.Millisecond)
		err := svc.DrainRunEvents(context.Background(), &domain.LogDrain{ID: "d", EndpointURL: srv.URL}, []domain.RunEvent{{ID: "evt-1"}})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "502")
		assert.Len(t, rec.snapshot(), 3, "one attempt plus two retries")
	})

	t.Run("EVT-196 a cancelled context stops the retries", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, func(int, drainRequest) int { return http.StatusInternalServerError })
		ctx, cancel := context.WithCancel(context.Background())
		svc := NewService().WithRetryBackoff(time.Hour, time.Hour)
		svc.sleep = func(ctx context.Context, _ time.Duration) error {
			cancel()
			return ctx.Err()
		}
		err := svc.DrainRunEvents(ctx, &domain.LogDrain{ID: "d", EndpointURL: srv.URL}, []domain.RunEvent{{ID: "evt-1"}})
		require.Error(t, err)
		assert.Len(t, rec.snapshot(), 1)
	})

	t.Run("EVT-196 a run that failed ahead of a delivered run is retried and never lost", func(t *testing.T) {
		t.Parallel()
		var failFirstRun atomic.Bool
		failFirstRun.Store(true)
		rec, srv := newDrainReceiver(t, func(_ int, req drainRequest) int {
			if failFirstRun.Load() && req.events[0].RunID == "run-0000" {
				return http.StatusServiceUnavailable
			}
			return http.StatusOK
		})
		runs, events := drainRuns(3, base)
		w := NewWorker(newDrainStore(srv.URL, map[string][]domain.JobRun{"proj-1": runs}, events), NewService(), time.Hour)

		w.tick(context.Background())
		w.mu.Lock()
		cp := w.checkpoints["drain-1"]
		w.mu.Unlock()
		assert.True(t, cp.FinishedAt.IsZero(), "the checkpoint stays before the failed run")

		failFirstRun.Store(false)
		w.tick(context.Background())

		delivered := map[string]int{}
		for _, id := range rec.eventIDs() {
			delivered[id]++
		}
		assert.Equal(t, 2, delivered["evt-run-0000"], "the failed run is sent again")
		assert.Equal(t, 1, delivered["evt-run-0001"], "a run already delivered is not sent again")
		assert.Equal(t, 1, delivered["evt-run-0002"])

		w.mu.Lock()
		cp = w.checkpoints["drain-1"]
		w.mu.Unlock()
		assert.Equal(t, "run-0002", cp.RunID)
	})
}

type drainCounter struct {
	metric.Int64Counter
	mu     sync.Mutex
	counts map[string]int64
}

func (c *drainCounter) Add(_ context.Context, n int64, opts ...metric.AddOption) {
	cfg := metric.NewAddConfig(opts)
	attrs := cfg.Attributes()
	status, _ := attrs.Value("status")
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.counts == nil {
		c.counts = map[string]int64{}
	}
	c.counts[status.AsString()] += n
}

func TestEVT197_ClientErrorIsNotRetriedAndIsVisible(t *testing.T) {
	// Not parallel: the test swaps the default logger.
	base := time.Now().Add(-time.Hour)

	var logBuf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })

	for _, status := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusGone, http.StatusUnprocessableEntity, http.StatusFound} {
		t.Run(fmt.Sprintf("EVT-197 status %d is not retried and the run is marked dead", status), func(t *testing.T) {
			logBuf.Reset()
			rec, srv := newDrainReceiver(t, func(int, drainRequest) int { return status })
			runs, events := drainRuns(2, base)
			counter := &drainCounter{Int64Counter: noop.Int64Counter{}}
			w := NewWorker(newDrainStore(srv.URL, map[string][]domain.JobRun{"proj-1": runs}, events),
				NewService().WithRetryBackoff(time.Millisecond, time.Millisecond), time.Hour).WithEventsCounter(counter)

			w.tick(context.Background())

			assert.Len(t, rec.snapshot(), 2, "one request per run: no in-call retry and no next-tick retry of a dead run")
			w.mu.Lock()
			cp := w.checkpoints["drain-1"]
			failures := len(w.failCounts)
			w.mu.Unlock()
			assert.Equal(t, "run-0001", cp.RunID, "the dead runs are settled so the checkpoint moves on")
			assert.Zero(t, failures)

			counter.mu.Lock()
			assert.EqualValues(t, 2, counter.counts["dead"], "the dead events are counted for an operator")
			assert.Zero(t, counter.counts["error"])
			counter.mu.Unlock()

			out := logBuf.String()
			assert.Contains(t, out, "run marked dead")
			assert.Contains(t, out, "drain_id=drain-1")
			assert.Contains(t, out, "run_id=run-0000")
			assert.Contains(t, out, fmt.Sprintf("status_code=%d", status))

			w.tick(context.Background())
			assert.Len(t, rec.snapshot(), 2, "a later pass does not send the dead runs again")
		})
	}

	for _, status := range []int{http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError} {
		t.Run(fmt.Sprintf("EVT-197 status %d is retryable", status), func(t *testing.T) {
			logBuf.Reset()
			rec, srv := newDrainReceiver(t, func(call int, _ drainRequest) int {
				if call == 1 {
					return status
				}
				return http.StatusOK
			})
			svc := NewService().WithRetryBackoff(time.Millisecond)
			err := svc.DrainRunEvents(context.Background(), &domain.LogDrain{ID: "d", EndpointURL: srv.URL}, []domain.RunEvent{{ID: "evt-1"}})
			require.NoError(t, err)
			assert.Len(t, rec.snapshot(), 2)
		})
	}
}

func TestEVT202_DrainSecretsNeverReachErrorsOrLogs(t *testing.T) {
	// Not parallel: the test swaps the default logger.
	base := time.Now().Add(-time.Hour)

	const (
		bearer = "bearer-secret-7f3a9c"
		pass   = "basic-password-91b2d4"
		header = "header-secret-55e0aa"
		query  = "query-secret-c8d1e2"
	)

	cases := []struct {
		name  string
		drain domain.LogDrain
		path  string
	}{
		{name: "bearer token", drain: domain.LogDrain{AuthType: "bearer", AuthConfig: map[string]string{"token": bearer}}},
		{name: "basic password", drain: domain.LogDrain{AuthType: "basic", AuthConfig: map[string]string{"username": "ops", "password": pass}}},
		{name: "header value", drain: domain.LogDrain{AuthType: "header", AuthConfig: map[string]string{"X-Api-Key": header}}},
		{name: "secret in the URL query", drain: domain.LogDrain{AuthType: "none"}, path: "/ingest?token=" + query},
	}
	secrets := []string{bearer, pass, header, query}

	failures := []struct {
		name   string
		status int
	}{
		{name: "5xx", status: http.StatusInternalServerError},
		{name: "4xx", status: http.StatusBadRequest},
	}

	for _, tc := range cases {
		for _, fail := range failures {
			t.Run(fmt.Sprintf("EVT-202 %s on a %s answer", tc.name, fail.name), func(t *testing.T) {
				var logBuf bytes.Buffer
				previous := slog.Default()
				slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
				t.Cleanup(func() { slog.SetDefault(previous) })

				_, srv := newDrainReceiver(t, func(int, drainRequest) int { return fail.status })
				drain := tc.drain
				drain.ID = "drain-1"
				drain.ProjectID = "proj-1"
				drain.EndpointURL = srv.URL + tc.path

				events := []domain.RunEvent{{ID: "evt-1", RunID: "run-1"}}
				err := NewService().DrainRunEvents(context.Background(), &drain, events)
				require.Error(t, err)
				for _, secret := range secrets {
					assert.NotContains(t, err.Error(), secret, "returned error")
				}

				runs, evs := drainRuns(1, base)
				w := NewWorker(newDrainStore(drain.EndpointURL, map[string][]domain.JobRun{"proj-1": runs}, evs), NewService(), time.Hour)
				w.store.(*mockDrainStore).enabledDrains[0] = drain
				w.tick(context.Background())
				for _, secret := range secrets {
					assert.NotContains(t, logBuf.String(), secret, "log output")
				}
			})
		}
	}

	t.Run("EVT-202 a transport failure does not echo the query or the auth value", func(t *testing.T) {
		var logBuf bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		t.Cleanup(func() { slog.SetDefault(previous) })

		srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		url := srv.URL + "/ingest?token=" + query
		srv.Close() // connection refused

		drain := domain.LogDrain{
			ID: "drain-1", ProjectID: "proj-1", EndpointURL: url,
			AuthType: "bearer", AuthConfig: map[string]string{"token": bearer},
		}
		err := NewService().DrainRunEvents(context.Background(), &drain, []domain.RunEvent{{ID: "evt-1"}})
		require.Error(t, err)
		assert.NotContains(t, err.Error(), query)
		assert.NotContains(t, err.Error(), bearer)
		assert.Contains(t, err.Error(), "/ingest", "the host and path stay for diagnosis")

		runs, evs := drainRuns(1, base)
		store := newDrainStore(url, map[string][]domain.JobRun{"proj-1": runs}, evs)
		store.enabledDrains[0] = drain
		NewWorker(store, NewService(), time.Hour).tick(context.Background())
		assert.NotContains(t, logBuf.String(), query)
		assert.NotContains(t, logBuf.String(), bearer)
	})

	t.Run("EVT-202 userinfo in the endpoint URL is not logged", func(t *testing.T) {
		out := redactedEndpoint(parseOrEmpty("https://user:hunter2pass@logs.example.com/in?token=abc#frag"))
		assert.Equal(t, "https://logs.example.com/in", out)
	})

	t.Run("EVT-202 the original cause is still reachable for classification", func(t *testing.T) {
		_, srv := newDrainReceiver(t, func(int, drainRequest) int { return http.StatusBadRequest })
		err := NewService().DrainRunEvents(context.Background(),
			&domain.LogDrain{ID: "d", EndpointURL: srv.URL, AuthType: "bearer", AuthConfig: map[string]string{"token": bearer}},
			[]domain.RunEvent{{ID: "evt-1"}})
		var statusErr *drainStatusError
		require.ErrorAs(t, err, &statusErr)
		assert.True(t, statusErr.permanent())
	})
}

func TestEVT243_TimeoutIsRetriedWithBackoff(t *testing.T) {
	t.Parallel()

	t.Run("EVT-243 a timed out attempt is retried after the backoff and then delivers", func(t *testing.T) {
		t.Parallel()
		var mu sync.Mutex
		calls := 0
		var tokens []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			calls++
			c := calls
			tokens = append(tokens, r.Header.Get(drainDedupeHeader))
			mu.Unlock()
			if c == 1 {
				select {
				case <-time.After(2 * time.Second):
				case <-r.Context().Done():
				}
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		svc := NewService().WithRetryBackoff(5 * time.Millisecond)
		svc.client.Timeout = 100 * time.Millisecond
		var slept []time.Duration
		svc.sleep = func(_ context.Context, d time.Duration) error {
			slept = append(slept, d)
			return nil
		}

		err := svc.DrainRunEvents(context.Background(), &domain.LogDrain{ID: "d", EndpointURL: srv.URL}, []domain.RunEvent{{ID: "evt-1"}})
		require.NoError(t, err)

		mu.Lock()
		defer mu.Unlock()
		assert.Equal(t, 2, calls)
		assert.Equal(t, tokens[0], tokens[1], "the retry after a timeout carries the same token")
		assert.Equal(t, []time.Duration{5 * time.Millisecond}, slept)
	})

	t.Run("EVT-243 a connection refused is retried and bounded", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		url := srv.URL
		srv.Close()

		var slept int
		svc := NewService().WithRetryBackoff(time.Millisecond, time.Millisecond, time.Millisecond)
		svc.sleep = func(context.Context, time.Duration) error {
			slept++
			return nil
		}
		err := svc.DrainRunEvents(context.Background(), &domain.LogDrain{ID: "d", EndpointURL: url}, []domain.RunEvent{{ID: "evt-1"}})
		require.Error(t, err)
		assert.Equal(t, 3, slept, "every retry in the list is used, and no more")
	})

	t.Run("EVT-243 a drain that always times out leaves the checkpoint for the next tick", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			select {
			case <-time.After(2 * time.Second):
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(srv.Close)

		runs, events := drainRuns(1, time.Now().Add(-time.Hour))
		svc := NewService()
		svc.client.Timeout = 50 * time.Millisecond
		w := NewWorker(newDrainStore(srv.URL, map[string][]domain.JobRun{"proj-1": runs}, events), svc, time.Hour)

		w.tick(context.Background())

		w.mu.Lock()
		cp := w.checkpoints["drain-1"]
		failures := w.failCounts["drain-1:run-0000"]
		w.mu.Unlock()
		assert.True(t, cp.FinishedAt.IsZero())
		assert.Equal(t, 1, failures)
	})
}
