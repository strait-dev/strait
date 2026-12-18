package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/pubsub"
)

// REST-541: an activity stream that cannot subscribe to one of its feeds ends at once, so the client tries again, and
// it gives its place and the feeds it had back.
func TestREST541_AnActivityStreamWithoutAFeedEndsAndFreesItsPlace(t *testing.T) {
	t.Parallel()
	opened, closed := 0, 0
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, &mockPublisher{
		subscribeFn: func(_ context.Context, channel string) (*pubsub.Subscription, error) {
			if channel == activityStreamEventTriggersChannel("proj-1") {
				return nil, errors.New("subscribe failed")
			}
			opened++
			return pubsub.NewSubscription(make(chan []byte), func() { closed++ }), nil
		},
	})
	srv.config.SSEMaxConnsPerProject = 1

	for range 2 {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, authedProjectRequest(http.MethodGet, "/v1/projects/proj-1/activity/stream/", "", "proj-1").WithContext(ctx))
		require.NoError(t, ctx.Err(), "the stream ended by itself")
		cancel()
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	}
	assert.Equal(t, 4, opened)
	assert.Equal(t, opened, closed)
}
