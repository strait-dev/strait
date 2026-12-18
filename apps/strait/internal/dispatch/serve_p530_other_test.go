package dispatch

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A call to a serve() handler is one short request: one POST with its body, one answer, no stream and no
// long poll, and the attempt ends it by its own deadline (DISP-144).
func TestOneCallIsOneShortRequest_DISP144(t *testing.T) {
	t.Parallel()

	t.Run("DISP-144 a call is a single POST with a body of known length and no stream", func(t *testing.T) {
		t.Parallel()
		var requests atomic.Int32
		var seen http.Request
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			seen = *r.Clone(r.Context())
			w.WriteHeader(http.StatusNoContent)
		}))
		t.Cleanup(srv.Close)

		_, err := Call(context.Background(), testHTTPTarget(srv.Client(), srv.URL), []byte(`{"step":1}`), testOptions())

		require.NoError(t, err)
		assert.EqualValues(t, 1, requests.Load(), "one call is one request")
		assert.Equal(t, http.MethodPost, seen.Method)
		assert.EqualValues(t, len(`{"step":1}`), seen.ContentLength, "the body has a known length, so it is no stream")
		assert.Empty(t, seen.TransferEncoding)
		assert.NotContains(t, seen.Header.Get("Accept"), "event-stream")
		assert.Empty(t, seen.Header.Get("Upgrade"))
	})

	t.Run("DISP-144 a handler that never answers is cut at the deadline of the attempt, not waited for", func(t *testing.T) {
		t.Parallel()
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			<-release
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(func() { close(release); srv.Close() })
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		started := time.Now()

		result, err := Call(ctx, testHTTPTarget(srv.Client(), srv.URL), []byte(`{}`), testOptions())

		require.ErrorIs(t, err, ErrCallTimedOut)
		assert.True(t, result.AttemptExpired)
		assert.Less(t, time.Since(started), 5*time.Second, "the call is bound by the attempt, never open past it")
	})
}

// A handler that answers after the time the host allows is seen as a timed out call: the late answer is not
// used, whatever it holds (DISP-151).
func TestHostLimitShorterThanTheWork_DISP151(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(500 * time.Millisecond):
			_, _ = w.Write([]byte(`{"late":true}`))
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	result, err := Call(ctx, testHTTPTarget(srv.Client(), srv.URL), []byte(`{}`), testOptions())

	require.ErrorIs(t, err, ErrCallTimedOut)
	assert.True(t, result.AttemptExpired)
	assert.Empty(t, result.Output, "an answer that comes after the limit is never read")
}

// A handler that refuses the signature answers 401, which Strait records as a rejection that is not retried
// (DISP-146).
func TestRejectedSignatureIsRecordedAndNotRetried_DISP146(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		err := callStatus(t, status, nil)

		rejected := requireRejected(t, err)
		assert.Equal(t, status, rejected.Status)
		assert.False(t, rejected.Retryable(), "status %d is not retried", status)
	}
}
