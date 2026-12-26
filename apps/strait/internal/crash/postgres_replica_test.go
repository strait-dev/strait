//go:build crash

//nolint:paralleltest // crash tests run one at a time
package crash

import (
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

// namedServer accepts connections, greets each with one byte, and holds it open
// until the client leaves. It returns its address.
func namedServer(t *testing.T, name byte) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx // a loopback listener of the test
	require.NoError(t, err)
	serving := tasks.New(t)
	serving.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			serving.Go(func() {
				defer conn.Close()
				_, _ = conn.Write([]byte{name})
				_, _ = io.Copy(io.Discard, conn)
			})
		}
	})
	t.Cleanup(func() {
		_ = listener.Close()
		serving.Wait()
	})
	return listener.Addr().String()
}

// greeting dials the proxy and returns the connection and the name of the server
// behind it, or 0 when the proxy closed the connection without one.
func greeting(t *testing.T, p *PostgresProxy) (conn net.Conn, server byte) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", p.Addr(), time.Second) //nolint:noctx // bounded by its own timeout
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn, nextByte(t, conn)
}

// nextByte reads one byte, or 0 when the other side closed the connection.
func nextByte(t *testing.T, conn net.Conn) byte {
	t.Helper()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	buf := make([]byte, 1)
	if _, err := conn.Read(buf); err != nil {
		require.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the connection is still open")
		return 0
	}
	return buf[0]
}

func TestPostgresProxyRepoint(t *testing.T) {
	const oldPrimary, newPrimary, refused = byte('o'), byte('n'), byte(0)
	proxy, err := newPostgresProxy(t.Context(), namedServer(t, oldPrimary))
	require.NoError(t, err)
	// Runs before the servers' cleanups, which wait for their connections.
	t.Cleanup(proxy.Close)
	promoted := namedServer(t, newPrimary)

	before, server := greeting(t, proxy)
	require.Equal(t, oldPrimary, server)
	proxy.mu.Lock()
	dialing := proxy.route
	proxy.mu.Unlock()

	t.Run("DUR-435 a cut proxy drops its connections and refuses new ones", func(t *testing.T) {
		proxy.Cut()
		assert.Equal(t, refused, nextByte(t, before), "a connection outlived the cut")
		_, server := greeting(t, proxy)
		assert.Equal(t, refused, server, "a connection was served during the cut")
	})

	t.Run("DUR-435 after a repoint every connection reaches the promoted server", func(t *testing.T) {
		proxy.Repoint(promoted)
		for range 20 {
			_, server := greeting(t, proxy)
			assert.Equal(t, newPrimary, server)
		}
	})

	t.Run("DUR-435 a connection the old primary accepted before the repoint is not served after it", func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		defer server.Close()
		assert.False(t, proxy.track(dialing, &postgresLink{client: client, server: server}))
	})

	t.Run("DUR-435 a repoint without a cut drops the open connections", func(t *testing.T) {
		open, server := greeting(t, proxy)
		require.Equal(t, newPrimary, server)
		proxy.Repoint(namedServer(t, oldPrimary))
		assert.Equal(t, refused, nextByte(t, open))
	})
}
