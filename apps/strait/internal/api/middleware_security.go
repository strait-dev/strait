package api

import (
	"net/http"
	"strings"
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
	{http.CanonicalHeaderKey(securityHeaderCSP), []string{"default-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"}},
	{http.CanonicalHeaderKey(securityHeaderReferrerPolicy), []string{"no-referrer"}},
	{http.CanonicalHeaderKey(securityHeaderPermissionsPolicy), []string{"camera=(), microphone=(), geolocation=(), payment=()"}},
	{http.CanonicalHeaderKey(securityHeaderCrossDomainPolicies), []string{"none"}},
	{http.CanonicalHeaderKey("Cross-Origin-Resource-Policy"), []string{"same-origin"}},
	{http.CanonicalHeaderKey("Cache-Control"), []string{"no-store"}},
	{http.CanonicalHeaderKey("Pragma"), []string{"no-cache"}},
}

var securityHeaderHSTSValues = []string{"max-age=63072000; includeSubDomains"}

var securityHeaderHSTSKey = http.CanonicalHeaderKey(securityHeaderHSTS)

func (s *Server) securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		for i := range securityHeaderValues {
			h[securityHeaderValues[i].key] = securityHeaderValues[i].values[:1:1]
		}

		if s.requestIsHTTPS(r) {
			h[securityHeaderHSTSKey] = securityHeaderHSTSValues[:1:1]
		}

		next.ServeHTTP(&serverHeaderStripper{ResponseWriter: w}, r)
	})
}

var fingerprintHeaders = []string{
	"Server",
	"X-Powered-By",
	"X-Aspnet-Version",
	"X-Aspnetmvc-Version",
}

// serverHeaderStripper wraps http.ResponseWriter to strip server fingerprint
// headers before they are sent.
type serverHeaderStripper struct {
	http.ResponseWriter
}

func (s *serverHeaderStripper) WriteHeader(code int) {
	s.stripFingerprintHeaders()
	s.ResponseWriter.WriteHeader(code)
}

func (s *serverHeaderStripper) Write(b []byte) (int, error) {
	s.stripFingerprintHeaders()
	return s.ResponseWriter.Write(b)
}

// Flush delegates to the underlying ResponseWriter if it supports http.Flusher.
// This is required for SSE streaming to work correctly.
func (s *serverHeaderStripper) Flush() {
	s.stripFingerprintHeaders()
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap returns the underlying ResponseWriter for middleware that needs
// to inspect the original writer (e.g. chi's timeout middleware).
func (s *serverHeaderStripper) Unwrap() http.ResponseWriter {
	return s.ResponseWriter
}

func (s *serverHeaderStripper) stripFingerprintHeaders() {
	h := s.Header()
	for _, name := range fingerprintHeaders {
		h.Del(name)
	}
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

	return forwardedProto(r) == "https"
}

// forwardedProto returns the rightmost X-Forwarded-Proto value across every
// header line and comma-separated hop. A proxy that appends its own line after
// an attacker-supplied one would otherwise let the attacker choose the scheme.
func forwardedProto(r *http.Request) string {
	rightmost := ""
	for _, line := range r.Header.Values("X-Forwarded-Proto") {
		for part := range strings.SplitSeq(line, ",") {
			if value := strings.TrimSpace(part); value != "" {
				rightmost = strings.ToLower(value)
			}
		}
	}
	return rightmost
}
