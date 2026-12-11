package api

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pubsub"
)

type sseFixture struct {
	server      *Server
	url         string
	feed        chan []byte
	reconnected chan struct{}
	overflowed  chan struct{}
	closed      atomic.Int64
}

var sseRoutes = map[string]string{
	"run status":    "/v1/runs/run-1/stream",
	"activity":      "/v1/projects/proj-1/activity/stream",
	"event trigger": "/v1/events/key-1/stream",
}

func newSSEFixture(t *testing.T, writeTimeout time.Duration) *sseFixture {
	t.Helper()
	store := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: id, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning, Attempt: 1}, nil
		},
		GetEventTriggerByEventKeyForProjectFunc: func(context.Context, string, string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{ID: "evt-1", ProjectID: "proj-1", EventKey: "key-1", Status: domain.EventTriggerStatusWaiting}, nil
		},
	}
	f := &sseFixture{feed: make(chan []byte, 8), reconnected: make(chan struct{}, 1), overflowed: make(chan struct{}, 1)}
	var once sync.Once
	publisher := &mockPublisher{
		subscribeFn: func(context.Context, string) (*pubsub.Subscription, error) {
			// The activity stream subscribes three times; one of them
			// carries the gap.
			var gap, overflow <-chan struct{}
			once.Do(func() { gap, overflow = f.reconnected, f.overflowed })
			return pubsub.NewSubscriptionWithGaps(f.feed, gap, overflow, func() { f.closed.Add(1) }), nil
		},
	}
	f.server = NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:  "test-secret-value",
			JWTSigningKey:   testJWTSigningKey,
			SSEWriteTimeout: writeTimeout,
		},
		Store:  store,
		Queue:  &mockQueue{},
		PubSub: publisher,
	})
	t.Cleanup(f.server.Close)
	ts := httptest.NewServer(f.server)
	t.Cleanup(ts.Close)
	f.url = ts.URL
	return f
}

func (f *sseFixture) open(t *testing.T, path string) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, f.url+path, http.NoBody)
	require.NoError(t, err)
	request.Header.Set("X-Internal-Secret", "test-secret-value")
	request.Header.Set("X-Project-Id", "proj-1")
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	t.Cleanup(func() { _ = response.Body.Close() })
	require.Equal(t, http.StatusOK, response.StatusCode)
	return response
}

func requireStreamEnds(t *testing.T, response *http.Response) {
	t.Helper()
	started := time.Now()
	_, err := io.Copy(io.Discard, bufio.NewReader(response.Body))
	require.NoError(t, err, "the stream did not end cleanly")
	require.Less(t, time.Since(started), 5*time.Second)
}

func TestEVT259_ShutdownEndsOpenStreams(t *testing.T) {
	t.Parallel()
	for name, path := range sseRoutes {
		t.Run("EVT-259 "+name, func(t *testing.T) {
			t.Parallel()
			f := newSSEFixture(t, time.Second)
			response := f.open(t, path) //nolint:bodyclose // open closes the body when the test ends.

			f.server.Close()

			requireStreamEnds(t, response)
		})
	}
}

// TestEVT265_AGapEndsTheStream covers a reconnect to Redis: the client has to
// reconnect and read the state again, because nothing replays what was lost.
func TestEVT265_AGapEndsTheStream(t *testing.T) {
	t.Parallel()
	for name, path := range sseRoutes {
		t.Run("EVT-265 "+name, func(t *testing.T) {
			t.Parallel()
			f := newSSEFixture(t, time.Second)
			response := f.open(t, path) //nolint:bodyclose // open closes the body when the test ends.

			f.reconnected <- struct{}{}

			requireStreamEnds(t, response)
		})
	}
}

// TestEVT265_AnOverflowEndsTheActivityStream covers a stream that did not read in time: its
// subscription dropped the oldest updates, which nothing replays, so the stream ends and the client
// reads the state again.
func TestEVT265_AnOverflowEndsTheActivityStream(t *testing.T) {
	t.Parallel()
	f := newSSEFixture(t, time.Second)
	response := f.open(t, sseRoutes["activity"]) //nolint:bodyclose // open closes the body when the test ends.

	f.overflowed <- struct{}{}

	requireStreamEnds(t, response)
}

func TestEVT266_AClientThatStopsReadingIsCutOff(t *testing.T) {
	t.Parallel()
	for name, path := range sseRoutes {
		t.Run("EVT-266 "+name, func(t *testing.T) {
			t.Parallel()
			f := newSSEFixture(t, 200*time.Millisecond)
			f.open(t, path) //nolint:bodyclose // open closes the body when the test ends.
			message := []byte(`{"id":"evt-1","project_id":"proj-1","status":"waiting","pad":"` +
				strings.Repeat("x", 1<<20) + `"}`)

			deadline := time.After(10 * time.Second)
			for f.closed.Load() == 0 {
				select {
				case f.feed <- message:
				case <-deadline:
					t.Fatal("the handler is still writing to a client that reads nothing")
				case <-time.After(10 * time.Millisecond):
				}
			}
		})
	}
}
