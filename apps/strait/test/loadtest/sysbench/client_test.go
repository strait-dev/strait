package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClientDo(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 a refusal carries its status and Retry-After", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "3")
			http.Error(w, "slow down", http.StatusTooManyRequests)
		}))
		t.Cleanup(srv.Close)

		status, err := newClient([]string{srv.URL}, 4).do(t.Context(), http.MethodGet, "/x", "", nil, nil)

		assert.Equal(t, http.StatusTooManyRequests, status)
		var refused *statusError
		require.ErrorAs(t, err, &refused)
		assert.Equal(t, 3*time.Second, refused.RetryAfter)
		assert.Contains(t, refused.Error(), "status 429")
	})

	t.Run("LOAD-033 setup requests each carry their own forwarded address until it is turned off", func(t *testing.T) {
		t.Parallel()

		var mu sync.Mutex
		var seen []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			seen = append(seen, r.Header.Get("X-Forwarded-For"))
			mu.Unlock()
			_, _ = w.Write([]byte(`{}`))
		}))
		t.Cleanup(srv.Close)
		c := newClient([]string{srv.URL}, 4)

		for range 3 {
			_, err := c.do(context.Background(), http.MethodGet, "/x", "", nil, nil)
			require.NoError(t, err)
		}
		c.spreadAddresses(false)
		_, err := c.do(context.Background(), http.MethodGet, "/x", "", nil, nil)
		require.NoError(t, err)

		require.Len(t, seen, 4)
		assert.Len(t, map[string]bool{seen[0]: true, seen[1]: true, seen[2]: true}, 3)
		assert.Empty(t, seen[3])
	})

	t.Run("LOAD-033 the internal secret and project header are sent", func(t *testing.T) {
		t.Parallel()

		var secret, project string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			secret, project = r.Header.Get("X-Internal-Secret"), r.Header.Get("X-Project-Id")
			_, _ = w.Write([]byte(`{}`))
		}))
		t.Cleanup(srv.Close)

		_, err := newClient([]string{srv.URL}, 4).do(t.Context(), http.MethodGet, "/x", "proj-1", nil, nil)

		require.NoError(t, err)
		assert.Equal(t, internalSecret, secret)
		assert.Equal(t, "proj-1", project)
	})
}

func TestRetryRefused(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 a refused call is repeated until the server accepts it", func(t *testing.T) {
		t.Parallel()

		var calls int
		err := retryRefused(t.Context(), func() error {
			calls++
			if calls < 3 {
				return &statusError{Method: http.MethodPost, Path: "/x", Status: http.StatusTooManyRequests}
			}
			return nil
		})

		require.NoError(t, err)
		assert.Equal(t, 3, calls)
	})

	t.Run("LOAD-033 an answer other than 429 is returned at once", func(t *testing.T) {
		t.Parallel()

		var calls int
		err := retryRefused(t.Context(), func() error {
			calls++
			return &statusError{Method: http.MethodPost, Path: "/x", Status: http.StatusInternalServerError}
		})

		var failed *statusError
		require.ErrorAs(t, err, &failed)
		assert.Equal(t, http.StatusInternalServerError, failed.Status)
		assert.Equal(t, 1, calls)
	})

	t.Run("LOAD-033 a cancelled context ends the wait", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		var calls int
		err := retryRefused(ctx, func() error {
			calls++
			cancel()
			return &statusError{Method: http.MethodPost, Path: "/x", Status: http.StatusTooManyRequests, RetryAfter: time.Minute}
		})

		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, 1, calls)
	})
}

func TestClientCreateJob(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 a job create refused while the server sheds load is created on the next try", func(t *testing.T) {
		t.Parallel()

		var mu sync.Mutex
		var posts int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			posts++
			n := posts
			mu.Unlock()
			if n == 1 {
				http.Error(w, "database admission control throttled", http.StatusTooManyRequests)
				return
			}
			_, _ = w.Write([]byte(`{"id":"job_1"}`))
		}))
		t.Cleanup(srv.Close)

		id, err := newClient([]string{srv.URL}, 4).createJob(t.Context(), jobSpec{Project: "p", Name: "j", EndpointURL: "http://x"})

		require.NoError(t, err)
		assert.Equal(t, "job_1", id)
		mu.Lock()
		defer mu.Unlock()
		assert.Equal(t, 2, posts)
	})
}
