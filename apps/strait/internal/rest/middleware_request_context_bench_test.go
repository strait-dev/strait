package rest

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// BenchmarkAttachAuditContext covers the one compact context node and one
// request copy that every request pays before authentication.
func BenchmarkAttachAuditContext(b *testing.B) {
	srv := &Server{}
	handler := srv.attachAuditContext(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	req := httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/v2/jobs", nil)
	rec := &headerOnlyWriter{header: make(http.Header)}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		handler.ServeHTTP(rec, req)
	}
}
