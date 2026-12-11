package api

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/pubsub"
)

func activityUpdate(table, aggregateID string, seq int) []byte {
	return fmt.Appendf(nil, `{"id":"event-%d","seq":%d,"table":%q,"aggregate_id":%q}`, seq, seq, table, aggregateID)
}

// activityStreamRecorder is a response writer that can be read while the handler
// is still writing to it.
type activityStreamRecorder struct {
	mu   sync.Mutex
	body bytes.Buffer
}

func (r *activityStreamRecorder) Header() http.Header { return http.Header{} }
func (r *activityStreamRecorder) WriteHeader(int)     {}
func (r *activityStreamRecorder) Flush()              {}

func (r *activityStreamRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.body.Write(p)
}

func (r *activityStreamRecorder) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.body.String()
}

func TestActivityStreamOrder(t *testing.T) {
	t.Parallel()

	t.Run("O3 EVT-056 an older update of an aggregate is held back", func(t *testing.T) {
		t.Parallel()
		var order activityStreamOrder
		assert.True(t, order.admit(activityUpdate("job_runs", "run-1", 5)))
		assert.False(t, order.admit(activityUpdate("job_runs", "run-1", 4)))
		assert.True(t, order.admit(activityUpdate("job_runs", "run-1", 5)), "a repeat is the client's to drop")
		assert.True(t, order.admit(activityUpdate("job_runs", "run-1", 6)))
		assert.True(t, order.admit(activityUpdate("job_runs", "run-2", 1)))
		assert.True(t, order.admit(activityUpdate("workflow_runs", "run-1", 1)))
	})

	t.Run("a message with no sequence passes", func(t *testing.T) {
		t.Parallel()
		var order activityStreamOrder
		assert.True(t, order.admit([]byte(`not json`)))
		assert.True(t, order.admit([]byte(`{"id":"event"}`)))
		assert.True(t, order.admit([]byte(`{"id":"event"}`)))
	})

	t.Run("a connection remembers a bounded number of aggregates", func(t *testing.T) {
		t.Parallel()
		var order activityStreamOrder
		for i := range 3 * activityStreamRememberedAggregates {
			require.True(t, order.admit(activityUpdate("job_runs", fmt.Sprintf("run-%d", i), i+1)))
		}
		assert.LessOrEqual(t, len(order.recent), activityStreamRememberedAggregates)
		assert.LessOrEqual(t, len(order.older), activityStreamRememberedAggregates)
		newest := 3*activityStreamRememberedAggregates - 1
		assert.False(t, order.admit(activityUpdate("job_runs", fmt.Sprintf("run-%d", newest), 1)))
	})
}

func TestProjectActivityStream_Order(t *testing.T) {
	t.Parallel()

	t.Run("O3 EVT-056 the stream does not go back to an older state", func(t *testing.T) {
		t.Parallel()
		feed := make(chan []byte)
		pub := &mockPublisher{
			subscribeFn: func(_ context.Context, channel string) (*pubsub.Subscription, error) {
				ch := make(chan []byte)
				if channel == activityStreamJobRunsChannel("proj-1") {
					ch = feed
				}
				return pubsub.NewSubscription(ch, func() {}), nil
			},
		}
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, pub)

		reqCtx, cancelReq := context.WithCancel(t.Context())
		defer cancelReq()
		rctx := chi.NewRouteContext()
		rctx.URLParams.Add("projectID", "proj-1")
		ctx := context.WithValue(reqCtx, chi.RouteCtxKey, rctx)
		ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
		r := authedRequest(http.MethodGet, "/v1/projects/proj-1/activity/stream/", "").WithContext(ctx)
		w := &activityStreamRecorder{}

		done := make(chan struct{})
		go func() {
			defer close(done)
			srv.handleProjectActivityStream(w, r)
		}()

		for _, seq := range []int{5, 4, 6} {
			select {
			case feed <- activityUpdate("job_runs", "run-1", seq):
			case <-time.After(2 * time.Second):
				require.Fail(t, "the activity stream did not read its feed")
			}
		}
		require.Eventually(t, func() bool { return strings.Contains(w.String(), `"seq":6`) }, 2*time.Second, 5*time.Millisecond)
		cancelReq()
		<-done

		assert.Contains(t, w.String(), `"seq":5`)
		assert.NotContains(t, w.String(), `"seq":4`)
	})
}

// admit is admitFrame for a message that is not parsed yet.
func (o *activityStreamOrder) admit(msg []byte) bool {
	return o.admitFrame(activityFrames.frameFor(msg))
}
