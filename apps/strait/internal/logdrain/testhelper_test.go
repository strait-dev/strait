package logdrain

import (
	"context"
	"net/http"

	"strait/internal/httputil"
)

// init lets the audit SIEM drain tests reach httptest servers. Tests use
// httptest.NewServer, which binds to 127.0.0.1, and the SSRF guard correctly
// rejects loopback addresses. The API handlers still validate URLs at
// creation and update time as defense in depth.
func init() {
	newAuditSIEMTransport = func(httputil.Guard) *http.Transport {
		return httputil.NewExternalTransport(httputil.AllowPrivate(true))
	}
}

// newTestService is a Service whose endpoint check and transport let the
// loopback servers of the tests through.
func newTestService() *Service {
	svc := NewService(httputil.AllowPrivate(true))
	svc.validate = func(context.Context, string) error { return nil }
	return svc
}

// NewTestService is newTestService for the external test package.
func NewTestService() *Service { return newTestService() }
