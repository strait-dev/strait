package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

// decodeEnvelope parses the canonical error envelope and fails the test when the body is not
// JSON, which is how a framework default body (plain text or HTML) shows up.
func decodeEnvelope(t *testing.T, rec *httptest.ResponseRecorder) ErrorResponse {
	t.Helper()
	var env ErrorResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env), "body must be the JSON error envelope, got %q", rec.Body.String())
	require.NotNil(t, env.Error, "envelope must carry an error object")
	return env
}

func TestRESTRouterEnvelope(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, nil, nil)

	t.Run("REST-007 unknown route returns the JSON envelope with 404", func(t *testing.T) {
		t.Parallel()
		for _, path := range []string{"/v2/no-such-route", "/no-such-route", "/v2/jobs/j1/no-such-child"} {
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, authedRequest(http.MethodGet, path, ""))

			require.Equal(t, http.StatusNotFound, rec.Code, path)
			assert.Contains(t, rec.Header().Get("Content-Type"), "application/json", path)
			env := decodeEnvelope(t, rec)
			assert.Equal(t, ErrorCodeNotFound, env.Error.Code, path)
			assert.NotEmpty(t, env.RequestID, "the envelope carries the request id: %s", path)
			assert.NotContains(t, strings.ToLower(rec.Body.String()), "<html", path)
			assert.NotContains(t, rec.Body.String(), "page not found", path)
		}
	})

	t.Run("REST-008 wrong method returns 405 in the envelope with an Allow header", func(t *testing.T) {
		t.Parallel()
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, authedRequest(http.MethodDelete, "/v2/jobs", ""))

		require.Equal(t, http.StatusMethodNotAllowed, rec.Code)
		assert.Contains(t, rec.Header().Get("Content-Type"), "application/json")
		env := decodeEnvelope(t, rec)
		assert.Equal(t, ErrorCodeMethodNotAllowed, env.Error.Code)
		allow := rec.Header().Values("Allow")
		assert.Contains(t, allow, "GET")
		assert.Contains(t, allow, "POST")
		assert.NotContains(t, allow, "DELETE")
	})
}

func TestRESTMalformedJSON(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, nil, nil)

	t.Run("REST-012 malformed JSON returns 400 bad_request without echoing the body", func(t *testing.T) {
		t.Parallel()
		const marker = "sk_live_marker_4242"
		body := `{"name":"` + marker + `", "slug": ` + marker + `, ]`
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, authedRequest(http.MethodPost, "/v2/jobs", body))

		require.Equal(t, http.StatusBadRequest, rec.Code)
		env := decodeEnvelope(t, rec)
		assert.Equal(t, ErrorCodeBadRequest, env.Error.Code)
		assert.NotContains(t, rec.Body.String(), marker, "the raw body must not be echoed")
		assert.NotContains(t, rec.Body.String(), body)
	})
}

func TestRESTRequestTimeout(t *testing.T) {
	t.Parallel()

	t.Run("REST-009 a request past the timeout is ended with the envelope and the work is interrupted", func(t *testing.T) {
		t.Parallel()
		interrupted := make(chan error, 1)
		ms := &APIStoreMock{
			ListJobsFunc: func(ctx context.Context, _ store.TenantScope, _ int, _ *domain.PageCursor) ([]domain.Job, error) {
				select {
				case <-ctx.Done():
					interrupted <- ctx.Err()
					return nil, ctx.Err()
				case <-time.After(10 * time.Second):
					interrupted <- nil
					return nil, nil
				}
			},
		}
		srv := newTestServerWithRequestTimeout(t, ms, 50*time.Millisecond)

		rec := httptest.NewRecorder()
		started := time.Now()
		srv.ServeHTTP(rec, authedProjectRequest(http.MethodGet, "/v2/jobs", "", "proj-1"))

		assert.Less(t, time.Since(started), 5*time.Second, "the request is ended near the timeout, not at the slow handler's pace")
		require.Equal(t, http.StatusGatewayTimeout, rec.Code)
		env := decodeEnvelope(t, rec)
		assert.Equal(t, ErrorCodeGatewayTimeout, env.Error.Code)
		select {
		case err := <-interrupted:
			require.ErrorIs(t, err, context.DeadlineExceeded, "the module call sees its context end")
		case <-time.After(2 * time.Second):
			t.Fatal("the slow module call was never interrupted")
		}
	})

	t.Run("REST-009 a request that finishes before the timeout is untouched", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			ListJobsFunc: func(context.Context, store.TenantScope, int, *domain.PageCursor) ([]domain.Job, error) {
				return nil, nil
			},
		}
		srv := newTestServerWithRequestTimeout(t, ms, 5*time.Second)

		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, authedProjectRequest(http.MethodGet, "/v2/jobs", "", "proj-1"))

		assert.Equal(t, http.StatusOK, rec.Code)
	})
}

func newTestServerWithRequestTimeout(t *testing.T, s APIStore, timeout time.Duration) *Server {
	t.Helper()
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       testJWTSigningKey,
			RequestTimeout:      timeout,
		},
		Store: s,
		Queue: &mockQueue{},
	})
	closeOnCleanup(t, srv)
	return srv
}

func TestRESTIdempotencyStoreDown(t *testing.T) {
	t.Parallel()

	run := func(t *testing.T, failOpen bool) (*httptest.ResponseRecorder, bool) {
		t.Helper()
		ms := &APIStoreMock{
			TryAcquireIdempotencyKeyFunc: func(context.Context, store.ProjectScope, string, string, time.Duration) (string, int, http.Header, []byte, error) {
				return "", 0, nil, nil, errors.New("connection refused")
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		srv.config.IdempotencyFailOpen = failOpen

		var handlerRan bool
		wrapped := srv.idempotencyMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			handlerRan = true
			w.WriteHeader(http.StatusCreated)
		}))
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs", nil)
		r.Header.Set("Idempotency-Key", "store-down")
		r = r.WithContext(idempotencyTestCtx(r.Context(), "proj-1"))
		rec := httptest.NewRecorder()
		wrapped.ServeHTTP(rec, r)
		return rec, handlerRan
	}

	t.Run("REST-051 an unreachable store fails closed with 503 and the handler does not run", func(t *testing.T) {
		t.Parallel()
		rec, handlerRan := run(t, false)

		require.Equal(t, http.StatusServiceUnavailable, rec.Code)
		assert.Equal(t, ErrorCodeServiceUnavailable, decodeEnvelope(t, rec).Error.Code)
		assert.False(t, handlerRan, "a non-idempotent write must not run without its key")
	})

	t.Run("REST-051 the documented fail-open flag runs the handler without dedupe", func(t *testing.T) {
		t.Parallel()
		rec, handlerRan := run(t, true)

		assert.Equal(t, http.StatusCreated, rec.Code)
		assert.True(t, handlerRan)
	})
}

func TestRESTPagination(t *testing.T) {
	t.Parallel()

	jobsAt := func(n int) []domain.Job {
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		jobs := make([]domain.Job, 0, n)
		for i := range n {
			jobs = append(jobs, domain.Job{ID: fmt.Sprintf("job-%d", i), ProjectID: "proj-1", CreatedAt: base.Add(-time.Duration(i) * time.Minute)})
		}
		return jobs
	}
	list := func(t *testing.T, rows int) (map[string]any, []any) {
		t.Helper()
		var gotLimit int
		ms := &APIStoreMock{
			ListJobsFunc: func(_ context.Context, _ store.TenantScope, limit int, _ *domain.PageCursor) ([]domain.Job, error) {
				gotLimit = limit
				return jobsAt(min(rows, limit)), nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, authedProjectRequest(http.MethodGet, "/v2/jobs?limit=2", "", "proj-1"))
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, 3, gotLimit, "the handler reads one row past the page to learn whether more remain")
		var body map[string]any
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
		data, ok := body["data"].([]any)
		require.True(t, ok, "data must be an array")
		return body, data
	}

	t.Run("REST-123 exactly limit items left reports no more pages and no cursor", func(t *testing.T) {
		t.Parallel()
		body, data := list(t, 2)

		assert.Len(t, data, 2)
		assert.Equal(t, false, body["has_more"])
		assert.NotContains(t, body, "next_cursor")
	})

	t.Run("REST-124 more than limit items left trims the page and sets the cursor", func(t *testing.T) {
		t.Parallel()
		body, data := list(t, 3)

		assert.Len(t, data, 2, "the extra row is trimmed")
		assert.Equal(t, true, body["has_more"])
		cursor, ok := body["next_cursor"].(string)
		require.True(t, ok, "next_cursor must be set")
		last, ok := data[1].(map[string]any)
		require.True(t, ok)
		createdAt, ok := last["created_at"].(string)
		require.True(t, ok)
		parsed, err := time.Parse(time.RFC3339Nano, createdAt)
		require.NoError(t, err)
		id, ok := last["id"].(string)
		require.True(t, ok)
		assert.Equal(t, domain.NewPageCursor(parsed, id).String(), cursor, "the cursor is the last returned row, not the trimmed one")
	})
}
