package rest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every route is under /v2, but for the health checks, the metrics, the documents and schemas, and the sign-in metadata that
// its standard puts under /.well-known.
func TestREST157_EveryRouteIsUnderV2(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	count := 0
	require.NoError(t, chi.Walk(srv.router, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		count++
		switch {
		case strings.HasPrefix(route, "/v2/"), strings.HasPrefix(route, "/health"), strings.HasPrefix(route, "/.well-known/"), route == "/metrics", strings.HasPrefix(route, "/reference"), strings.HasPrefix(route, "/schemas/"):
		default:
			assert.Fail(t, "a route has no version", "%s %s", method, route)
		}
		return nil
	}))
	assert.Greater(t, count, 300)
}

// The first version is gone for every caller, and the answer is the error every client reads.
func TestREST158_V1IsNotServed(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	for _, path := range []string{"/v1", "/v1/", "/v1/jobs", "/v1/runs/run-1", "/v1/anything/at/all", "/sdk/v1/runs/run-1/complete", "/v2/no-such-thing"} {
		for _, signedIn := range []bool{true, false} {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
			if signedIn {
				r = authedRequest(http.MethodGet, path, "")
			}
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, r)
			if path == "/v2/no-such-thing" && !signedIn {
				assert.Equal(t, http.StatusUnauthorized, w.Code, path)
				continue
			}
			assert.Equal(t, http.StatusNotFound, w.Code, path)
			var answer ErrorResponse
			if assert.NoError(t, json.Unmarshal(w.Body.Bytes(), &answer), "%s: %s", path, w.Body) {
				assert.Equal(t, "not_found", answer.Error.Code, path)
				assert.NotEmpty(t, answer.Error.Message, path)
			}
		}
	}
}
