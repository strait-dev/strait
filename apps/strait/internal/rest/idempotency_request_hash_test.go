package rest

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// idempotencyKeyRows keeps one completed response per key with the request hash
// that claimed it, the way the store does.
func idempotencyKeyRows() *APIStoreMock {
	type row struct {
		hash   string
		status int
		body   []byte
		done   bool
	}
	rows := map[string]*row{}
	return &APIStoreMock{
		TryAcquireIdempotencyKeyFunc: func(_ context.Context, _ store.ProjectScope, key, requestHash string, _ time.Duration) (string, int, http.Header, []byte, error) {
			held, ok := rows[key]
			switch {
			case !ok:
				rows[key] = &row{hash: requestHash}
				return store.IdempotencyAcquired, 0, nil, nil, nil
			case held.hash != requestHash:
				return store.IdempotencyMismatch, 0, nil, nil, nil
			case !held.done:
				return store.IdempotencyPending, 0, nil, nil, nil
			}
			return store.IdempotencyComplete, held.status, nil, held.body, nil
		},
		CompleteIdempotencyKeyFunc: func(_ context.Context, _ store.ProjectScope, key string, status int, _ http.Header, body []byte) error {
			rows[key].status, rows[key].body, rows[key].done = status, append([]byte(nil), body...), true
			return nil
		},
	}
}

func TestIdempotencyMiddleware_RequestHash(t *testing.T) {
	t.Parallel()

	// serve sends POSTs with one key through the middleware to a handler that
	// echoes the body it read.
	serve := func(t *testing.T) (send func(target, body string) *httptest.ResponseRecorder, ran *[]string) {
		t.Helper()
		ran = &[]string{}
		srv := newTestServer(t, idempotencyKeyRows(), &mockQueue{}, nil)
		srv.maxRequestBodySize = 256
		wrapped := srv.idempotencyMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			*ran = append(*ran, string(body))
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write(body)
		}))
		return func(target, body string) *httptest.ResponseRecorder {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, target, strings.NewReader(body))
			r = r.WithContext(idempotencyTestCtx(r.Context(), "proj-1"))
			r.Header.Set("Idempotency-Key", "order-1")
			w := httptest.NewRecorder()
			wrapped.ServeHTTP(w, r)
			return w
		}, ran
	}

	t.Run("REST-061 SEC-065 the same key with another body is refused with 422", func(t *testing.T) {
		t.Parallel()
		send, ran := serve(t)

		require.Equal(t, http.StatusCreated, send("/v2/jobs", `{"n":1}`).Code)
		w := send("/v2/jobs", `{"n":2}`)

		assert.Equal(t, http.StatusUnprocessableEntity, w.Code)
		assert.Contains(t, w.Body.String(), "idempotency key reused with a different request")
		assert.NotContains(t, w.Body.String(), `"n":1`, "the stored response is not shown to another request")
		assert.Empty(t, w.Header().Get("Idempotency-Replayed"))
		assert.Equal(t, []string{`{"n":1}`}, *ran, "the handler reads the whole body and runs once")
	})

	t.Run("REST-061 the same JSON written another way is the same request", func(t *testing.T) {
		t.Parallel()
		send, ran := serve(t)

		require.Equal(t, http.StatusCreated, send("/v2/jobs", `{"a":1,"b":{"c":2,"d":3}}`).Code)
		w := send("/v2/jobs", "{ \"b\": {\"d\":3, \"c\":2},\n \"a\": 1 }")

		assert.Equal(t, http.StatusCreated, w.Code)
		assert.Equal(t, "true", w.Header().Get("Idempotency-Replayed"))
		assert.Len(t, *ran, 1)
	})

	t.Run("REST-061 large integers that differ are different requests", func(t *testing.T) {
		t.Parallel()
		send, _ := serve(t)

		require.Equal(t, http.StatusCreated, send("/v2/jobs", `{"id":9007199254740993}`).Code)
		assert.Equal(t, http.StatusUnprocessableEntity, send("/v2/jobs", `{"id":9007199254740992}`).Code)
	})

	t.Run("REST-061 a body that is not JSON is compared byte for byte", func(t *testing.T) {
		t.Parallel()
		send, _ := serve(t)

		require.Equal(t, http.StatusCreated, send("/v2/jobs", `{"a":1} trailing`).Code)
		assert.Equal(t, http.StatusCreated, send("/v2/jobs", `{"a":1} trailing`).Code)
		assert.Equal(t, http.StatusUnprocessableEntity, send("/v2/jobs", `{"a":1}  trailing`).Code)
	})

	t.Run("REST-061 another query string is another request", func(t *testing.T) {
		t.Parallel()
		send, ran := serve(t)

		require.Equal(t, http.StatusCreated, send("/v2/jobs?a=1&b=2", `{}`).Code)
		assert.Equal(t, http.StatusCreated, send("/v2/jobs?b=2&a=1", `{}`).Code, "parameter order does not matter")
		assert.Equal(t, http.StatusUnprocessableEntity, send("/v2/jobs?a=9&b=2", `{}`).Code)
		assert.Len(t, *ran, 1)
	})

	t.Run("a body over the request limit is refused before the key is claimed", func(t *testing.T) {
		t.Parallel()
		send, ran := serve(t)

		w := send("/v2/jobs", `{"n":"`+strings.Repeat("x", 300)+`"}`)
		assert.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
		assert.Empty(t, *ran)
		assert.Equal(t, http.StatusCreated, send("/v2/jobs", `{"n":1}`).Code, "the key is still free")
	})
}
