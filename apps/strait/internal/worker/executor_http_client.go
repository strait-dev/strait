package worker

import (
	"net/http"

	"strait/internal/dispatch"
)

const defaultExecutorHTTPTimeout = dispatch.DefaultHTTPTimeout

func resolveExecutorHTTPClient(cfg ExecutorConfig) *http.Client { //nolint:gocritic // reads a copy of the config the executor is built from
	if cfg.HTTPClient != nil {
		return cfg.HTTPClient
	}
	return dispatch.NewHTTPClient(dispatch.HTTPClientConfig{
		Timeout:               cfg.ExecutorHTTPTimeout,
		IdleConnTimeout:       cfg.ExecutorIdleConnTimeout,
		AllowPrivateEndpoints: cfg.AllowPrivateEndpoints,
		// Every run of one job calls the same endpoint, so the pool can hold
		// that many calls to one host at once; idle connections for all of
		// them keep a burst from paying a handshake per call.
		MaxIdleConnsPerHost: cfg.Pool.Concurrency(),
	})
}
