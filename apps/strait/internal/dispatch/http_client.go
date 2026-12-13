package dispatch

import (
	"net/http"
	"time"

	"strait/internal/httputil"
)

const (
	// DefaultHTTPTimeout is the ceiling on one HTTP call.
	DefaultHTTPTimeout     = 300 * time.Second
	defaultIdleConnTimeout = 90 * time.Second

	// defaultMaxIdleConnsPerHost and defaultMaxIdleConns bound the kept-alive
	// connections when the caller does not size them.
	defaultMaxIdleConnsPerHost = 10
	defaultMaxIdleConns        = 100
)

// HTTPClientConfig configures the guarded client for customer endpoints.
type HTTPClientConfig struct {
	// Timeout is the ceiling on one call; zero uses DefaultHTTPTimeout.
	Timeout time.Duration
	// IdleConnTimeout closes idle connections; zero uses 90 seconds.
	IdleConnTimeout time.Duration
	// AllowPrivateEndpoints lets local development call private addresses.
	AllowPrivateEndpoints bool
	// MaxIdleConnsPerHost is how many connections to one endpoint stay open
	// between calls; zero uses 10. A caller that runs more calls at once than
	// this against one endpoint should pass its concurrency: every call past
	// the limit closes its connection on return and the next call pays a new
	// TCP and TLS handshake.
	MaxIdleConnsPerHost int
}

// NewHTTPClient returns the client for customer endpoints: every dial passes the
// SSRF guard, no redirect is followed, and a redirect answer carries no Location
// header (see httputil.WithoutRedirectLocation).
func NewHTTPClient(cfg HTTPClientConfig) *http.Client {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultHTTPTimeout
	}
	idleTimeout := cfg.IdleConnTimeout
	if idleTimeout <= 0 {
		idleTimeout = defaultIdleConnTimeout
	}

	perHost := cfg.MaxIdleConnsPerHost
	if perHost <= 0 {
		perHost = defaultMaxIdleConnsPerHost
	}

	transport := httputil.NewExternalTransport(httputil.AllowPrivate(cfg.AllowPrivateEndpoints))
	transport.MaxIdleConns = max(defaultMaxIdleConns, perHost)
	transport.MaxIdleConnsPerHost = perHost
	transport.IdleConnTimeout = idleTimeout
	transport.TLSHandshakeTimeout = 10 * time.Second

	return &http.Client{
		Timeout:   timeout,
		Transport: httputil.WithoutRedirectLocation(transport),
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
