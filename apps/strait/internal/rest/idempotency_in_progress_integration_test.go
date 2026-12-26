//go:build integration

package rest

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

// The request that takes a key keeps its row uncommitted until it ends, so a
// repeat that waited for it would hold a connection for that long.
func TestIdempotencyTx_RepeatedKeyInProgress(t *testing.T) {
	t.Run("REST-445 repeats of a running request get 409 at once and one of them runs", func(t *testing.T) {
		const requests = 8
		h := newIdemTxHarness(t, nil)
		h.status.Store(http.StatusCreated)
		finish := make(chan struct{})
		serve := h.handler
		h.handler = h.srv.rlsTxMiddleware(h.srv.idempotencyMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			h.calls.Add(1)
			<-finish
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"run-1"}`))
		})))

		codes := make(chan int, requests)
		wg := tasks.New(t)
		for range requests {
			wg.Go(func() { codes <- h.do("order-1").Code })
		}
		deadline := time.NewTimer(5 * time.Second)
		defer deadline.Stop()
		answered := 0
	collect:
		for answered < requests-1 {
			select {
			case code := <-codes:
				answered++
				assert.Equal(t, http.StatusConflict, code)
			case <-deadline.C:
				break collect
			}
		}
		close(finish)
		wg.Wait()

		require.Equal(t, requests-1, answered, "every repeat is answered while the first request still runs")
		assert.Equal(t, http.StatusCreated, <-codes)
		assert.EqualValues(t, 1, h.calls.Load())

		h.handler = serve
		retry := h.do("order-1")
		assert.Equal(t, http.StatusCreated, retry.Code)
		assert.Equal(t, "true", retry.Header().Get("Idempotency-Replayed"))
	})
}
