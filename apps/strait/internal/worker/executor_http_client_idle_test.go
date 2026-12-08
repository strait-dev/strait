package worker

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The dispatch client keeps one idle connection per call the pool can run at
// once, so a burst to one endpoint reuses connections instead of dialing again.
func TestResolveExecutorHTTPClientSizesIdleConnectionsToThePool(t *testing.T) {
	t.Parallel()

	pool := NewPool(64)
	t.Cleanup(func() { _ = pool.Shutdown(t.Context()) })

	transport, ok := baseTransport(resolveExecutorHTTPClient(ExecutorConfig{Pool: pool}))
	require.True(t, ok)
	assert.Equal(t, 64, transport.MaxIdleConnsPerHost)
	assert.GreaterOrEqual(t, transport.MaxIdleConns, 64)

	transport, ok = baseTransport(resolveExecutorHTTPClient(ExecutorConfig{}))
	require.True(t, ok)
	assert.Equal(t, 10, transport.MaxIdleConnsPerHost, "no pool keeps the default")
}

// baseTransport returns the *http.Transport under the wrapper the executor's
// client puts around it.
func baseTransport(client *http.Client) (*http.Transport, bool) {
	wrapper, ok := client.Transport.(interface{ Unwrap() http.RoundTripper })
	if !ok {
		return nil, false
	}
	transport, ok := wrapper.Unwrap().(*http.Transport)
	return transport, ok
}

func mustBaseTransport(tb testing.TB, client *http.Client) *http.Transport {
	tb.Helper()
	transport, ok := baseTransport(client)
	require.True(tb, ok, "the client's transport does not wrap an *http.Transport")
	return transport
}
