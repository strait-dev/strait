package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"strait/internal/pubsub"
)

// TestProjectActivityStream_FanoutDrains locks in that a stream that ends leaves nothing behind: the
// handler starts no goroutine of its own, and it closes its three subscriptions. The subscription
// channels here never close, so the handler can only end through the client's context.
//
//nolint:paralleltest // counts goroutines of the whole process.
func TestProjectActivityStream_FanoutDrains(t *testing.T) {
	baseline := goleak.IgnoreCurrent()
	ignoreCacheCleanup := goleak.IgnoreTopFunction("github.com/maypok86/otter/v2.(*cache[...]).periodicCleanUp")

	subscribed := make(chan struct{}, 8)
	pub := &mockPublisher{
		subscribeFn: func(_ context.Context, _ string) (*pubsub.Subscription, error) {
			ch := make(chan []byte) // never closed; exit only via ctx cancel
			sub := pubsub.NewSubscription(ch, func() {})
			subscribed <- struct{}{}
			return sub, nil
		},
	}
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, pub)

	w := httptest.NewRecorder()
	reqCtx, cancelReq := context.WithCancel(context.Background())
	defer cancelReq()
	r := authedRequest(http.MethodGet, "/v1/projects/proj-1/activity/stream/", "")
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("projectID", "proj-1")
	ctx := context.WithValue(reqCtx, chi.RouteCtxKey, rctx)
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	r = r.WithContext(ctx)

	done := make(chan struct{})
	go func() {
		srv.handleProjectActivityStream(w, r)
		close(done)
	}()

	// Wait until the stream holds all three feeds.
	for range 3 {
		select {
		case <-subscribed:
		case <-time.After(2 * time.Second):
			require.Fail(t, "timed out waiting for activity stream to subscribe")
		}
	}

	// Client disconnects.
	cancelReq()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.Fail(t, "handler did not return after client disconnect")
	}
	srv.Close()

	// No goroutine outlives the handler.
	goleak.VerifyNone(t, baseline, ignoreCacheCleanup)
}
