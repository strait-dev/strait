package worker

import (
	"net/http"

	"strait/internal/dispatch"
)

const defaultExecutorHTTPTimeout = dispatch.DefaultHTTPTimeout

func resolveExecutorHTTPClient(cfg ExecutorConfig) *http.Client {
	if cfg.HTTPClient != nil {
		return cfg.HTTPClient
	}
	return dispatch.NewHTTPClient(dispatch.HTTPClientConfig{
		Timeout:               cfg.ExecutorHTTPTimeout,
		IdleConnTimeout:       cfg.ExecutorIdleConnTimeout,
		AllowPrivateEndpoints: cfg.AllowPrivateEndpoints,
	})
}
