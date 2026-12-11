package httputil

import (
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// "::1" in an operator list is the IPv6 loopback address, not the
// IPv4-compatible spelling of 0.0.0.1, and it opens nothing else.
func TestSEC099_ListedIPv6LoopbackOpensLoopback(t *testing.T) {
	t.Parallel()

	for _, entry := range []string{"::1", "::1/128"} {
		list, err := ParsePrivateAllowlist([]string{entry})
		require.NoError(t, err)
		guard := Allowing(list)

		require.NoError(t, guard.Validate(context.Background(), "http://[::1]:8080/drain"), entry)
		var dialed string
		_, err = safeDialContext(list, func(_ context.Context, _, address string) (net.Conn, error) {
			dialed = address
			return nil, nil //nolint:nilnil // the fake answers with no address and no error
		})(context.Background(), "tcp", "[::1]:8080")
		require.NoError(t, err, entry)
		assert.Equal(t, "[::1]:8080", dialed, entry)

		for _, refused := range []string{"http://127.0.0.1", "http://[::]", "http://[::2]", "http://0.0.0.1"} {
			require.Error(t, guard.Validate(context.Background(), refused), "%s opens %s", entry, refused)
		}
	}

	// A listed name still never reaches loopback unless loopback is listed.
	named, err := ParsePrivateAllowlist([]string{"collector.internal"})
	require.NoError(t, err)
	assert.False(t, named.permitsIP(net.ParseIP("::1"), true))
}
