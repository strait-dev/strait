//go:build integration

package worker_test

import (
	"net/http"
	"time"

	"strait/internal/dispatch"
)

// loopbackHTTPClient is the client the executor builds, allowed to reach the
// loopback endpoints of a test. A client with no transport is refused.
func loopbackHTTPClient() *http.Client {
	return dispatch.NewHTTPClient(dispatch.HTTPClientConfig{Timeout: 5 * time.Second, AllowPrivateEndpoints: true})
}
