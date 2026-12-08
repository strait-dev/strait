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

	transport, ok := resolveExecutorHTTPClient(ExecutorConfig{Pool: pool}).Transport.(*http.Transport)
	require.True(t, ok)
	assert.Equal(t, 64, transport.MaxIdleConnsPerHost)
	assert.GreaterOrEqual(t, transport.MaxIdleConns, 64)

	transport, ok = resolveExecutorHTTPClient(ExecutorConfig{}).Transport.(*http.Transport)
	require.True(t, ok)
	assert.Equal(t, 10, transport.MaxIdleConnsPerHost, "no pool keeps the default")
}
