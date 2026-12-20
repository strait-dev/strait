package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// TestCanonicalizeIdempotencyPath_REST056 is the unit-level table for the
// canonicalization rules: same logical resource regardless of trailing
// slash, double slashes, or dot segments. Case is preserved because route
// matching is case-sensitive.
func TestCanonicalizeIdempotencyPath_REST056(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", "/"},
		{"root", "/", "/"},
		{"plain", "/v2/jobs", "/v2/jobs"},
		{"trailing_slash", "/v2/jobs/", "/v2/jobs"},
		{"double_slash", "/v2//jobs", "/v2/jobs"},
		{"triple_slash", "/v2///jobs", "/v2/jobs"},
		{"dot_segment", "/v2/./jobs", "/v2/jobs"},
		{"parent_segment", "/v2/foo/../jobs", "/v2/jobs"},
		{"uppercase", "/V1/Jobs", "/V1/Jobs"},
		{"mixed_case_with_slash", "/V1/JOBS/", "/V1/JOBS"},
		{"already_clean", "/v2/jobs/abc", "/v2/jobs/abc"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want,
				canonicalizeIdempotencyPath(
					tc.in))
		})
	}
}

// TestIdempotencyKeySurvivesPathCosmetics is the middleware-level
// regression: two requests that differ only in trailing slash, double
// slashes, or dot segments must hash to the SAME composite key, so the second
// call replays the cached response instead of re-executing.
func TestIdempotencyKeySurvivesPathCosmetics(t *testing.T) {
	t.Parallel()

	cases := [][2]string{
		{"/v2/jobs", "/v2/jobs/"},
		{"/v2/jobs", "/v2//jobs"},
		{"/v2/jobs/abc", "/v2/jobs/./abc"},
	}

	for _, pair := range cases {
		t.Run(pair[0]+"_vs_"+pair[1], func(t *testing.T) {
			t.Parallel()

			var (
				mu          sync.Mutex
				acquireKeys []string
			)
			ms := &APIStoreMock{
				TryAcquireIdempotencyKeyFunc: func(_ context.Context, _ store.ProjectScope, key string, _ string, _ time.Duration) (string, int, http.Header, []byte, error) {
					mu.Lock()
					defer mu.Unlock()
					acquireKeys = append(acquireKeys, key)
					return "acquired", 0, nil, nil, nil
				},
				CompleteIdempotencyKeyFunc: func(context.Context, store.ProjectScope, string, int, http.Header, []byte) error {
					return nil
				},
			}
			srv := newTestServer(t, ms, &mockQueue{}, nil)
			handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			})
			wrapped := srv.idempotencyMiddleware(handler)

			for _, p := range pair {
				r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, p, nil)
				r.Header.Set("Idempotency-Key", "shared")
				ctx := context.WithValue(r.Context(), ctxProjectIDKey, "proj-1")
				ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:alice")
				r = r.WithContext(ctx)
				wrapped.ServeHTTP(httptest.NewRecorder(), r)
			}

			mu.Lock()
			defer mu.Unlock()
			require.Len(t,
				acquireKeys,
				2)
			require.Equal(t, acquireKeys[1], acquireKeys[0])
		})
	}
}

// TestIdempotencyKeyDistinguishesDifferentResources is the negative
// guard: canonicalization must NOT collapse genuinely different paths.
func TestIdempotencyKeyDistinguishesDifferentResources(t *testing.T) {
	t.Parallel()

	pairs := [][2]string{
		{"/v2/jobs", "/v2/runs"},
		{"/v2/jobs/abc", "/v2/jobs/def"},
		{"/v2/jobs", "/v2/sdk/jobs"},
		{"/v2/jobs", "/V1/Jobs"},
	}

	for _, pair := range pairs {
		t.Run(pair[0]+"_vs_"+pair[1], func(t *testing.T) {
			t.Parallel()

			var (
				mu          sync.Mutex
				acquireKeys []string
			)
			ms := &APIStoreMock{
				TryAcquireIdempotencyKeyFunc: func(_ context.Context, _ store.ProjectScope, key string, _ string, _ time.Duration) (string, int, http.Header, []byte, error) {
					mu.Lock()
					defer mu.Unlock()
					acquireKeys = append(acquireKeys, key)
					return "acquired", 0, nil, nil, nil
				},
				CompleteIdempotencyKeyFunc: func(context.Context, store.ProjectScope, string, int, http.Header, []byte) error {
					return nil
				},
			}
			srv := newTestServer(t, ms, &mockQueue{}, nil)
			handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
			wrapped := srv.idempotencyMiddleware(handler)

			for _, p := range pair {
				r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, p, nil)
				r.Header.Set("Idempotency-Key", "shared")
				ctx := context.WithValue(r.Context(), ctxProjectIDKey, "proj-1")
				ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:alice")
				r = r.WithContext(ctx)
				wrapped.ServeHTTP(httptest.NewRecorder(), r)
			}

			mu.Lock()
			defer mu.Unlock()
			require.Len(t,
				acquireKeys,
				2)
			require.NotEqual(t, acquireKeys[1], acquireKeys[0])
		})
	}
}
