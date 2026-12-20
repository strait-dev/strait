package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pubsub"
)

// A run that ends after the handler read it and before the subscription was made publishes to nobody, so the
// stream says the run has ended, as it does for a run that ended earlier (REST-513).
func TestHandleRunStream_RunThatEndsBeforeTheSubscriptionEndsTheStream_REST513(t *testing.T) {
	t.Parallel()

	for _, path := range []string{"/stream", "/chunk-stream"} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			var ended atomic.Bool
			run := func(_ context.Context, id string) (*domain.JobRun, error) {
				status := domain.RunStateRunning
				if ended.Load() {
					status = domain.RunStateCompleted
				}
				return &domain.JobRun{ID: id, JobID: "job-1", ProjectID: "proj-1", Status: status, Attempt: 1}, nil
			}
			pub := &mockPublisher{
				subscribeFn: func(context.Context, string) (*pubsub.Subscription, error) {
					ended.Store(true)
					_, cancel := context.WithCancel(context.Background())
					return pubsub.NewSubscription(make(chan []byte), cancel), nil
				},
			}
			srv := newTestServer(t, &APIStoreMock{GetRunFunc: run}, &mockQueue{}, pub)

			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			req := authedProjectRequest(http.MethodGet, "/v2/runs/run-1"+path, "", "proj-1").WithContext(ctx)
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)

			require.NoError(t, ctx.Err(), "the stream was still open, with nothing sent, when the client gave up: %q", rec.Body.String())
			assert.Equal(t, http.StatusGone, rec.Code, rec.Body.String())
		})
	}
}
