package rest

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// BenchmarkSecurityHeaders is the headers every response of every route
// carries. The middleware runs first in the chain, so its cost is paid by every
// request.
func BenchmarkSecurityHeaders(b *testing.B) {
	handler := (&Server{}).securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/", nil)
	b.ReportAllocs()
	for b.Loop() {
		rec := &headerOnlyWriter{header: make(http.Header, 12)}
		handler.ServeHTTP(rec, req)
	}
}

// BenchmarkSecurityHeadersWithRequestLogger covers the outer response writer
// layering: requestLogger reuses the pooled securityHeaders writer instead of
// wrapping it in another response writer.
func BenchmarkSecurityHeadersWithRequestLogger(b *testing.B) {
	srv := &Server{}
	handler := srv.securityHeaders(srv.requestLogger(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})))
	req := httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/", nil)
	rec := &headerOnlyWriter{header: make(http.Header, 12)}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		handler.ServeHTTP(rec, req)
	}
}

// headerOnlyWriter keeps the benchmark on the middleware: a recorder would add
// its own header snapshot to every iteration.
type headerOnlyWriter struct{ header http.Header }

func (w *headerOnlyWriter) Header() http.Header         { return w.header }
func (w *headerOnlyWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *headerOnlyWriter) WriteHeader(int)             {}

// A middleware that hands out shared header values must not let one response
// change another's, even through Add.
func TestSecurityHeadersAreNotSharedBetweenResponses(t *testing.T) {
	t.Parallel()

	handler := (&Server{}).securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Add("X-Frame-Options", "SAMEORIGIN")
		w.Header().Add("Cache-Control", "private")
	}))
	first := httptest.NewRecorder()
	handler.ServeHTTP(first, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
	second := httptest.NewRecorder()
	handler.ServeHTTP(second, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))

	require.Equal(t, []string{"DENY", "SAMEORIGIN"}, second.Header().Values("X-Frame-Options"))
	require.Equal(t, []string{"no-store", "private"}, second.Header().Values("Cache-Control"))
}
