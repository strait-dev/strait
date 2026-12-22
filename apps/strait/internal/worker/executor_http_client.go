package worker

import (
	"net/http"
	"time"

	"strait/internal/dispatch"
)

// defaultExecutorHTTPTimeout is how long an attempt of a job without a timeout of its own may take.
const defaultExecutorHTTPTimeout = 300 * time.Second

func resolveDefaultAttemptTimeout(d time.Duration) time.Duration {
	if d <= 0 {
		return defaultExecutorHTTPTimeout
	}
	return d
}

// resolveExecutorHTTPClient returns the client of the calls. It has no timeout of its own: the context of an
// attempt bounds its call, and a job may ask for longer than any one default.
func resolveExecutorHTTPClient(cfg ExecutorConfig) *http.Client { //nolint:gocritic // reads a copy of the config the executor is built from
	if cfg.HTTPClient != nil {
		return cfg.HTTPClient
	}
	return dispatch.NewHTTPClient(dispatch.HTTPClientConfig{
		IdleConnTimeout:       cfg.ExecutorIdleConnTimeout,
		AllowPrivateEndpoints: cfg.AllowPrivateEndpoints,
		// Every run of one job calls the same endpoint, so the pool can hold
		// that many calls to one host at once; idle connections for all of
		// them keep a burst from paying a handshake per call.
		MaxIdleConnsPerHost: cfg.Pool.Concurrency(),
	})
}
