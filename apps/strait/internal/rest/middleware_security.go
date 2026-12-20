package rest

import (
	"io"
	"net/http"
	"strings"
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

// serverHeaderStripperPool reuses the response writer wrapper across requests.
// The wrapper clears its underlying writer before it returns to the pool, so a
// pooled wrapper never retains a previous request's ResponseWriter.
var serverHeaderStripperPool = sync.Pool{
	New: func() any { return new(serverHeaderStripper) },
}

func releaseServerHeaderStripper(stripper *serverHeaderStripper) {
	stripper.ResponseWriter = nil
	stripper.tee = nil
	stripper.status = 0
	stripper.bytesWritten = 0
	stripper.wroteHeader = false
	stripper.discard = false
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

var fingerprintHeaders = []string{
	"Server",
	"X-Powered-By",
	"X-Aspnet-Version",
	"X-Aspnetmvc-Version",
}

// serverHeaderStripper wraps http.ResponseWriter to strip server fingerprint
// headers before they are sent. It also tracks status and bytes written as a
// chi middleware.WrapResponseWriter, so requestLogger and requestMetrics can
// reuse this one pooled layer instead of stacking another response writer on
// top of it.
type serverHeaderStripper struct {
	http.ResponseWriter

	tee          io.Writer
	status       int
	bytesWritten int
	wroteHeader  bool
	discard      bool
}

var _ interface {
	http.ResponseWriter
	Status() int
	BytesWritten() int
	Tee(w io.Writer)
	Unwrap() http.ResponseWriter
	Discard()
} = (*serverHeaderStripper)(nil)

func (s *serverHeaderStripper) WriteHeader(code int) {
	if code >= 100 && code <= 199 && code != http.StatusSwitchingProtocols {
		if !s.discard {
			s.stripFingerprintHeaders()
			s.ResponseWriter.WriteHeader(code)
		}
		return
	}
	if s.wroteHeader {
		return
	}
	s.status = code
	s.wroteHeader = true
	if s.discard {
		return
	}
	s.stripFingerprintHeaders()
	s.ResponseWriter.WriteHeader(code)
}

//nolint:nestif // header write accounting keeps discard and tee in one path.
func (s *serverHeaderStripper) Write(b []byte) (int, error) {
	if !s.wroteHeader {
		s.WriteHeader(http.StatusOK)
	}
	var n int
	var err error
	if s.discard {
		if s.tee != nil {
			n, err = s.tee.Write(b)
		} else {
			n, err = io.Discard.Write(b)
		}
	} else {
		n, err = s.ResponseWriter.Write(b)
		if s.tee != nil {
			_, err2 := s.tee.Write(b[:n])
			if err == nil {
				err = err2
			}
		}
	}
	s.bytesWritten += n
	return n, err
}

// Flush delegates to the underlying ResponseWriter if it supports http.Flusher.
// This is required for SSE streaming to work correctly.
func (s *serverHeaderStripper) Flush() {
	if !s.wroteHeader {
		s.WriteHeader(http.StatusOK)
	}
	if s.discard {
		return
	}
	s.stripFingerprintHeaders()
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (s *serverHeaderStripper) Status() int {
	return s.status
}

func (s *serverHeaderStripper) BytesWritten() int {
	return s.bytesWritten
}

func (s *serverHeaderStripper) Tee(w io.Writer) {
	s.tee = w
}

func (s *serverHeaderStripper) Discard() {
	s.discard = true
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
