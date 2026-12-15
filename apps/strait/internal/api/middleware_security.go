package api

import (
	"net/http"
	"sync"
)

const (
	securityHeaderXContentTypeOptions = "X-Content-Type-Options"
	securityHeaderXFrameOptions       = "X-Frame-Options"
	securityHeaderXXSSProtection      = "X-XSS-Protection"
	securityHeaderHSTS                = "Strict-Transport-Security"
	securityHeaderCSP                 = "Content-Security-Policy"
	securityHeaderReferrerPolicy      = "Referrer-Policy"
	securityHeaderPermissionsPolicy   = "Permissions-Policy"
	securityHeaderCrossDomainPolicies = "X-Permitted-Cross-Domain-Policies"
)

// securityHeaderValues are the headers every response carries, with the
// canonical key (the form Header.Get and the wire use) and a one element value
// slice built once. Header.Set would
// canonicalize each key and allocate a slice per header on every request.
// Each slice is capped at its length, so Header.Add on a shared value copies
// before it appends; the value is never written in place.
var securityHeaderValues = []struct {
	key    string
	values []string
}{
	{http.CanonicalHeaderKey(securityHeaderXContentTypeOptions), []string{"nosniff"}},
	{http.CanonicalHeaderKey(securityHeaderXFrameOptions), []string{"DENY"}},
	{http.CanonicalHeaderKey(securityHeaderXXSSProtection), []string{"0"}},
	{http.CanonicalHeaderKey(securityHeaderCSP), []string{"default-src 'none'"}},
	{http.CanonicalHeaderKey(securityHeaderReferrerPolicy), []string{"no-referrer"}},
	{http.CanonicalHeaderKey(securityHeaderPermissionsPolicy), []string{"camera=(), microphone=(), geolocation=(), payment=()"}},
	{http.CanonicalHeaderKey(securityHeaderCrossDomainPolicies), []string{"none"}},
	{http.CanonicalHeaderKey("Cross-Origin-Resource-Policy"), []string{"same-origin"}},
	{http.CanonicalHeaderKey("Cache-Control"), []string{"no-store"}},
	{http.CanonicalHeaderKey("Pragma"), []string{"no-cache"}},
}

var securityHeaderHSTSValues = []string{"max-age=63072000; includeSubDomains"}

var securityHeaderHSTSKey = http.CanonicalHeaderKey(securityHeaderHSTS)

// serverHeaderStripperPool reuses the response writer wrapper across requests.
// The wrapper clears its underlying writer before it returns to the pool, so a
// pooled wrapper never retains a previous request's ResponseWriter.
var serverHeaderStripperPool = sync.Pool{
	New: func() any { return new(serverHeaderStripper) },
}

func releaseServerHeaderStripper(stripper *serverHeaderStripper) {
	stripper.ResponseWriter = nil
	serverHeaderStripperPool.Put(stripper)
}

func (s *Server) securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		for i := range securityHeaderValues {
			h[securityHeaderValues[i].key] = securityHeaderValues[i].values[:1:1]
		}

		if s.requestIsHTTPS(r) {
			h[securityHeaderHSTSKey] = securityHeaderHSTSValues[:1:1]
		}

		stripper, ok := serverHeaderStripperPool.Get().(*serverHeaderStripper)
		if !ok {
			stripper = &serverHeaderStripper{}
		}
		stripper.ResponseWriter = w
		defer releaseServerHeaderStripper(stripper)
		next.ServeHTTP(stripper, r)
	})
}

// serverHeaderStripper wraps http.ResponseWriter to strip the Server header
// before it is sent. This prevents reverse proxies from leaking version
// information via the Server response header.
type serverHeaderStripper struct {
	http.ResponseWriter
}

func (s *serverHeaderStripper) WriteHeader(code int) {
	s.Header().Del("Server")
	s.ResponseWriter.WriteHeader(code)
}

func (s *serverHeaderStripper) Write(b []byte) (int, error) {
	s.Header().Del("Server")
	return s.ResponseWriter.Write(b)
}

// Flush delegates to the underlying ResponseWriter if it supports http.Flusher.
// This is required for SSE streaming to work correctly.
func (s *serverHeaderStripper) Flush() {
	s.Header().Del("Server")
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap returns the underlying ResponseWriter for middleware that needs
// to inspect the original writer (e.g. chi's timeout middleware).
func (s *serverHeaderStripper) Unwrap() http.ResponseWriter {
	return s.ResponseWriter
}

func (s *Server) requestIsHTTPS(r *http.Request) bool {
	if r == nil {
		return false
	}

	if r.TLS != nil {
		return true
	}

	// Only honor X-Forwarded-Proto from a trusted reverse proxy. With no trusted
	// proxies configured, or when the direct peer is not one, any client could
	// spoof X-Forwarded-Proto: https on a plaintext connection and induce an HSTS
	// header. Mirrors realIP's trusted-proxy handling of X-Forwarded-For.
	if len(s.trustedProxies) == 0 || !ipInNets(remoteAddrIP(r), s.trustedProxies) {
		return false
	}

	return r.Header.Get("X-Forwarded-Proto") == "https"
}
