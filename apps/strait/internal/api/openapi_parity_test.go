package api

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

// The runtime OpenAPI document and the router name the same /v1 and /sdk/v1
// operations, so a client generated from the document can reach every route and
// the document offers none that is gone.
func TestOpenAPIParityWithRegisteredRoutes_REST371(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", http.NoBody))
	require.Equal(t, http.StatusOK, w.Code)
	var spec struct {
		Paths map[string]map[string]any `json:"paths"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &spec))
	require.NotEmpty(t, spec.Paths)

	versioned := func(path string) bool {
		return strings.HasPrefix(path, "/v1/") || strings.HasPrefix(path, "/sdk/v1/")
	}
	documented := map[string]bool{}
	for path, methods := range spec.Paths {
		for method := range methods {
			if versioned(path) {
				documented[strings.ToUpper(method)+" "+path] = true
			}
		}
	}

	registered := map[string]bool{}
	require.NoError(t, chi.Walk(srv.router, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		route = strings.ReplaceAll(route, "/*/", "/")
		if len(route) > 1 {
			route = strings.TrimSuffix(route, "/")
		}
		if versioned(route) && method != http.MethodOptions && method != http.MethodHead {
			registered[method+" "+route] = true
		}
		return nil
	}))
	require.NotEmpty(t, registered)

	for operation := range registered {
		assert.True(t, documented[operation], "%s is registered but not in the OpenAPI document", operation)
	}
	for operation := range documented {
		assert.True(t, registered[operation], "%s is in the OpenAPI document but not registered", operation)
	}
}
