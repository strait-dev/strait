package rest

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/pubsub"
)

type flushCountingRecorder struct {
	activityStreamRecorder

	flushes atomic.Int64
}

func (r *flushCountingRecorder) Flush() { r.flushes.Add(1) }

// TestProjectActivityStream_Batch locks in that the updates queued on a stream while it was busy
// are written with one flush, in the order they arrived, and that none is lost to the batching.
func TestProjectActivityStream_Batch(t *testing.T) {
	t.Parallel()

	const queued = 20
	feed := make(chan []byte, queued)
	for i := range queued {
		feed <- activityUpdate("job_runs", fmt.Sprintf("batch-run-%d", i), 1)
	}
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
	rctx.URLParams.Add("project_id", "proj-1")
	ctx := context.WithValue(reqCtx, chi.RouteCtxKey, rctx)
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	r := authedRequest(http.MethodGet, "/v2/activity/stream", "").WithContext(ctx)
	w := &flushCountingRecorder{}

	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.handleProjectActivityStream(w, r)
	}()
	require.Eventually(t, func() bool {
		return strings.Contains(w.String(), fmt.Sprintf("batch-run-%d", queued-1))
	}, 2*time.Second, 5*time.Millisecond)
	cancelReq()
	<-done

	body := w.String()
	last := -1
	for i := range queued {
		at := strings.Index(body, fmt.Sprintf(`"aggregate_id":"batch-run-%d"`, i))
		require.GreaterOrEqual(t, at, 0, "update %d was not written", i)
		assert.Greater(t, at, last, "update %d is out of order", i)
		last = at
	}
	assert.True(t, strings.HasPrefix(body, string(activityStreamKeepaliveFrame)),
		"a proxy passes the head of the stream on with its first bytes, so they do not wait for an update")
	// One flush for the head with those bytes, one for what was queued, and none for the
	// keepalive, which has not fired yet.
	assert.Equal(t, int64(2), w.flushes.Load())
}
