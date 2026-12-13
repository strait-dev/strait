package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pubsub"
)

// A run stream that lost messages ends, as the activity stream does, so that its
// client reads the state again. It ends even while it keeps overflowing.
func TestRunStreamsEndAfterAnOverflow(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct{ name, path string }{
		{name: "run stream", path: "/v1/runs/run-1/stream"},
		{name: "log stream", path: "/v1/runs/run-1/stream/logs"},
		{name: "chunk stream", path: "/v1/runs/run-1/stream/chunks"},
	} {
		t.Run("REST-355 "+tt.name, func(t *testing.T) {
			t.Parallel()

			ms := &APIStoreMock{
				GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
					return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: domain.RunStateRunning, Attempt: 1}, nil
				},
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			overflowed := make(chan struct{})
			closed := make(chan struct{})
			var feeder conc.WaitGroup
			defer feeder.Wait()
			defer close(closed)
			feeder.Go(func() {
				tick := time.NewTicker(10 * time.Millisecond)
				defer tick.Stop()
				for {
					select {
					case <-closed:
						return
					case <-tick.C:
					}
					select {
					case <-closed:
						return
					case overflowed <- struct{}{}:
					}
				}
			})
			pub := &mockPublisher{subscribeFn: func(context.Context, string) (*pubsub.Subscription, error) {
				return pubsub.NewSubscriptionWithGaps(make(chan []byte), nil, overflowed, func() {}), nil
			}}
			srv := newTestServer(t, ms, &mockQueue{}, pub)

			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, tt.path, "", "proj-1").WithContext(ctx))

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			assert.NoError(t, ctx.Err(), "the stream stayed open until the request was abandoned")
		})
	}
}
