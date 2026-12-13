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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"strait/internal/domain"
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
		for i := range req.events {
			e := &req.events[i]
			ids = append(ids, e.ID)
		}
	}
	return ids
}

func TestEVT196_ServerErrorThenSuccessLosesNothingAndRepeatsNothing(t *testing.T) {
	t.Parallel()

	t.Run("EVT-196 an in-call retry sends the same dedupe token and delivers", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, func(call int, _ drainRequest) int {
			if call == 1 {
				return http.StatusInternalServerError
			}
			return http.StatusOK
		})
		var slept []time.Duration
		svc := newTestService().WithRetryBackoff(250*time.Millisecond, time.Second)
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
		require.NoError(t, newTestService().DrainRunEvents(context.Background(), drain, []domain.RunEvent{{ID: "evt-1"}}))
		reqs := rec.snapshot()
		require.Len(t, reqs, 1)
		assert.NotEqual(t, "forged", reqs[0].token)
		assert.Equal(t, drainDedupeToken("drain-1", []domain.RunEvent{{ID: "evt-1"}}), reqs[0].token)
	})

	t.Run("EVT-196 retries stop at the end of the backoff list", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, func(int, drainRequest) int { return http.StatusBadGateway })
		svc := newTestService().WithRetryBackoff(time.Millisecond, time.Millisecond)
		err := svc.DrainRunEvents(context.Background(), &domain.LogDrain{ID: "d", EndpointURL: srv.URL}, []domain.RunEvent{{ID: "evt-1"}})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "502")
		assert.Len(t, rec.snapshot(), 3, "one attempt plus two retries")
	})

	t.Run("EVT-196 a cancelled context stops the retries", func(t *testing.T) {
		t.Parallel()
		rec, srv := newDrainReceiver(t, func(int, drainRequest) int { return http.StatusInternalServerError })
		ctx, cancel := context.WithCancel(context.Background())
		svc := newTestService().WithRetryBackoff(time.Hour, time.Hour)
		svc.sleep = func(ctx context.Context, _ time.Duration) error {
			cancel()
			return ctx.Err()
		}
		err := svc.DrainRunEvents(ctx, &domain.LogDrain{ID: "d", EndpointURL: srv.URL}, []domain.RunEvent{{ID: "evt-1"}})
		require.Error(t, err)
		assert.Len(t, rec.snapshot(), 1)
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

//nolint:paralleltest // replaces the process default logger
func TestEVT197_ClientErrorIsNotRetriedAndIsVisible(t *testing.T) {
	// Not parallel: the test swaps the default logger.
	var logBuf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })

	for _, status := range []int{
		http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusGone, http.StatusFound,
		http.StatusBadRequest, http.StatusUnprocessableEntity,
	} {
		t.Run(fmt.Sprintf("EVT-197 status %d is not retried and the run is marked dead", status), func(t *testing.T) {
			logBuf.Reset()
			rec, srv := newDrainReceiver(t, func(int, drainRequest) int { return status })
			memory := newMemoryStore(testDrain("drain-1", "proj-1", srv.URL))
			memory.feedRun("proj-1", "run-0000", 2)
			counter := &drainCounter{Int64Counter: noop.Int64Counter{}}
			w := NewWorker(memory, newTestService().WithRetryBackoff(time.Millisecond, time.Millisecond), time.Hour).
				WithEventsCounter(counter)

			drainDue(t, w)

			assert.Len(t, rec.snapshot(), 1, "no in-call retry and no later retry of a dead run")
			assert.Equal(t, int64(1), memory.cursor("drain-1").last, "the cursor moves past the dead run")

			counter.mu.Lock()
			assert.EqualValues(t, 2, counter.counts["dead"], "the dead events are counted for an operator")
			assert.Zero(t, counter.counts["error"])
			counter.mu.Unlock()

			out := logBuf.String()
			assert.Contains(t, out, "run marked dead")
			assert.Contains(t, out, "drain_id=drain-1")
			assert.Contains(t, out, "run_id=run-0000")
			assert.Contains(t, out, fmt.Sprintf("status_code=%d", status))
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
			svc := newTestService().WithRetryBackoff(time.Millisecond)
			err := svc.DrainRunEvents(context.Background(), &domain.LogDrain{ID: "d", EndpointURL: srv.URL}, []domain.RunEvent{{ID: "evt-1"}})
			require.NoError(t, err)
			assert.Len(t, rec.snapshot(), 2)
		})
	}
}

//nolint:paralleltest // replaces the process default logger
func TestEVT202_DrainSecretsNeverReachErrorsOrLogs(t *testing.T) {
	// Not parallel: the test swaps the default logger.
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
			t.Run(fmt.Sprintf("EVT-202 EVT-248 %s on a %s answer", tc.name, fail.name), func(t *testing.T) {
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
				err := newTestService().DrainRunEvents(context.Background(), &drain, events)
				require.Error(t, err)
				for _, secret := range secrets {
					assert.NotContains(t, err.Error(), secret, "returned error")
				}

				drain.Enabled = true
				memory := newMemoryStore(drain)
				memory.feedRun("proj-1", "run-1", 1)
				drainDue(t, NewWorker(memory, newTestService(), time.Hour))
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
		err := newTestService().DrainRunEvents(context.Background(), &drain, []domain.RunEvent{{ID: "evt-1"}})
		require.Error(t, err)
		assert.NotContains(t, err.Error(), query)
		assert.NotContains(t, err.Error(), bearer)
		assert.Contains(t, err.Error(), "/ingest", "the host and path stay for diagnosis")

		drain.Enabled = true
		memory := newMemoryStore(drain)
		memory.feedRun("proj-1", "run-1", 1)
		drainDue(t, NewWorker(memory, newTestService(), time.Hour))
		assert.NotContains(t, logBuf.String(), query)
		assert.NotContains(t, logBuf.String(), bearer)
	})

	t.Run("EVT-202 userinfo in the endpoint URL is not logged", func(t *testing.T) {
		out := redactedEndpoint(parseOrEmpty("https://user:hunter2pass@logs.example.com/in?token=abc#frag"))
		assert.Equal(t, "https://logs.example.com/in", out)
	})

	t.Run("EVT-202 the original cause is still reachable for classification", func(t *testing.T) {
		_, srv := newDrainReceiver(t, func(int, drainRequest) int { return http.StatusBadRequest })
		err := newTestService().DrainRunEvents(context.Background(),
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

		svc := newTestService().WithRetryBackoff(5 * time.Millisecond)
		svc.client.Timeout = 500 * time.Millisecond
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
		svc := newTestService().WithRetryBackoff(time.Millisecond, time.Millisecond, time.Millisecond)
		svc.sleep = func(context.Context, time.Duration) error {
			slept++
			return nil
		}
		err := svc.DrainRunEvents(context.Background(), &domain.LogDrain{ID: "d", EndpointURL: url}, []domain.RunEvent{{ID: "evt-1"}})
		require.Error(t, err)
		assert.Equal(t, 3, slept, "every retry in the list is used, and no more")
	})
}

// The body is the documented list of event objects, in docs "Log Event Format":
// these field names are the contract of every drain endpoint.
func TestEVT190_BodyFieldsAreTheDocumentedOnes(t *testing.T) {
	t.Parallel()

	var raw []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	drain := &domain.LogDrain{ID: "drain-1", EndpointURL: srv.URL}
	at := time.Date(2026, 3, 15, 10, 5, 23, 456_000_000, time.UTC)

	require.NoError(t, newTestService().DrainRunEvents(context.Background(), drain, []domain.RunEvent{
		{
			ID: "evt-1", RunID: "run-1", Type: domain.EventLog, Level: "error", Message: "boom",
			Data: json.RawMessage(`{"attempt":2}`), CreatedAt: at,
		},
		{ID: "evt-2", RunID: "run-1", Type: domain.EventLog, Message: "quiet", CreatedAt: at},
	}))

	var body []map[string]any
	require.NoError(t, json.Unmarshal(raw, &body))
	require.Len(t, body, 2)
	assert.Equal(t, map[string]any{
		"id": "evt-1", "run_id": "run-1", "type": "log", "level": "error", "message": "boom",
		"data": map[string]any{"attempt": float64(2)}, "created_at": "2026-03-15T10:05:23.456Z",
	}, body[0])
	assert.NotContains(t, body[1], "level", "an event with no level leaves the field out")
	assert.NotContains(t, body[1], "data", "an event with no data leaves the field out")
}
