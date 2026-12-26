package rest

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/testutil/telemetrytest"
)

// OBS-043: a request to every registered route has one server span, named by the route and not by the path, also
// when it is refused. The requests carry no credentials, so no handler needs a store.
//
//nolint:paralleltest // the recorder replaces the globals
func TestOBS043_EveryRouteHasASpan(t *testing.T) {
	rec := telemetrytest.Install(t)
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	const id = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"

	type registered struct{ method, route string }
	var routes []registered
	require.NoError(t, chi.Walk(srv.router, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		routes = append(routes, registered{method, strings.ReplaceAll(route, "/*/", "/")})
		return nil
	}))
	require.Greater(t, len(routes), 300, "the walk must reach the routes of the API")
	for _, r := range routes {
		segments := strings.Split(r.route, "/")
		for i, segment := range segments {
			if strings.HasPrefix(segment, "{") {
				segments[i] = id
			}
		}
		path := strings.ReplaceAll(strings.Join(segments, "/"), "*", "x")
		seen := len(rec.Spans())
		srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), r.method, path, nil))

		var server []string
		for _, span := range rec.Spans()[seen:] {
			if span.SpanKind() == trace.SpanKindServer {
				server = append(server, span.Name())
			}
		}
		if assert.Len(t, server, 1, "%s %s has one server span", r.method, r.route) {
			assert.NotContains(t, server[0], id, "the span is named by the route")
			got, ok := telemetrytest.Attribute(rec.Spans()[len(rec.Spans())-1], "http.route")
			assert.True(t, ok && strings.TrimSuffix(got.AsString(), "/") == strings.TrimSuffix(r.route, "/"),
				"%s %s has the route %s", r.method, r.route, got.AsString())
		}
	}
	assert.Empty(t, rec.Open())
}
