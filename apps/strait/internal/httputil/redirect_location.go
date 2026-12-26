package httputil

import "net/http"

// WithoutRedirectLocation wraps base so that a 3xx answer reaches the client
// without its Location header. net/http parses that header before it consults
// CheckRedirect and quotes it in the parse error, so removing it keeps every
// redirect a plain answer and keeps its destination out of errors and logs.
//
// base owns the SSRF guard: the wrapper only edits what comes back, so pass the
// transport NewExternalTransport built. The outbound client sweep accepts the
// wrapper only around a guarded transport.
func WithoutRedirectLocation(base http.RoundTripper) http.RoundTripper {
	return redirectLocationStripper{base: base}
}

type redirectLocationStripper struct {
	base http.RoundTripper
}

// RoundTrip delegates to the wrapped transport and drops Location from a
// redirect answer.
func (s redirectLocationStripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := s.base.RoundTrip(req)
	if resp != nil && resp.StatusCode >= http.StatusMultipleChoices && resp.StatusCode < http.StatusBadRequest {
		resp.Header.Del("Location")
	}
	return resp, err
}

// Unwrap returns the wrapped transport.
func (s redirectLocationStripper) Unwrap() http.RoundTripper { return s.base }
