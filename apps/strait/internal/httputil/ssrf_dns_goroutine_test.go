package httputil

import (
	"context"
	"errors"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// silentDNS makes every lookup of the test ask a name server that takes the
// question and never answers. asked gets one message per question.
func silentDNS(t *testing.T) (asked <-chan struct{}) {
	t.Helper()
	questions := make(chan struct{}, 64)
	orig := net.DefaultResolver
	t.Cleanup(func() { net.DefaultResolver = orig })
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
			client, server := net.Pipe()
			// The pipe closes with the lookup, so a test leaves no query behind.
			context.AfterFunc(ctx, func() {
				_ = client.Close()
				_ = server.Close()
			})
			return &silentConn{Conn: client, asked: questions}, nil
		},
	}
	return questions
}

// silentConn swallows what is written to it. A read blocks until it is closed.
type silentConn struct {
	net.Conn

	asked chan<- struct{}
}

func (c *silentConn) Write(b []byte) (int, error) {
	select {
	case c.asked <- struct{}{}:
	default:
	}
	return len(b), nil
}

// guardGoroutines returns the stacks of the goroutines that run the guard's lookup.
func guardGoroutines() []string {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	var found []string
	for stack := range strings.SplitSeq(string(buf), "\n\n") {
		if strings.Contains(stack, "httputil.lookupHostContext") {
			found = append(found, stack)
		}
	}
	return found
}

// The guard once ran net.LookupHost, which takes no context, in a goroutine of its own. The
// goroutine outlived a canceled request by the resolver's own timeouts, nothing waited for it, and
// a panic in it ended the process.
//
//nolint:paralleltest // changes net.DefaultResolver
func TestAGuardedLookupEndsWithItsCaller(t *testing.T) {
	t.Run("SEC-100 a canceled request returns at once and leaves no goroutine of the guard", func(t *testing.T) {
		asked := silentDNS(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := lookupHostContext(ctx, "slow-dns.example")
			done <- err
		}()
		select {
		case <-asked:
		case <-time.After(5 * time.Second):
			t.Fatal("the name server was never asked")
		}

		canceled := time.Now()
		cancel()

		select {
		case err := <-done:
			require.Error(t, err)
		case <-time.After(2 * time.Second):
			t.Fatal("the lookup held its caller after the request was canceled")
		}
		assert.Less(t, time.Since(canceled), time.Second)
		assert.Empty(t, guardGoroutines())
	})

	t.Run("SEC-100 a lookup without an answer ends at the guard's own deadline", func(t *testing.T) {
		silentDNS(t)
		orig := dnsLookupTimeout
		dnsLookupTimeout = 100 * time.Millisecond
		t.Cleanup(func() { dnsLookupTimeout = orig })

		started := time.Now()
		_, err := lookupHostContext(t.Context(), "slow-dns.example")

		require.Error(t, err)
		assert.GreaterOrEqual(t, time.Since(started), 100*time.Millisecond)
		assert.Less(t, time.Since(started), 2*time.Second)
		assert.Empty(t, guardGoroutines())
	})

	t.Run("SEC-100 a dial whose lookup has no answer is refused", func(t *testing.T) {
		silentDNS(t)
		dial := safeDialContext(nil, func(context.Context, string, string) (net.Conn, error) {
			t.Error("the dial ran although the lookup never answered")
			return nil, errors.New("unreachable")
		})
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		_, err := dial(ctx, "tcp", "slow-dns.example:443")

		require.EqualError(t, err, "ssrf: DNS lookup failed")
	})
}

//nolint:paralleltest // reads net.DefaultResolver, which other tests of the package change
func TestAGuardedLookupReturnsWhatLookupHostDoes(t *testing.T) {
	// SEC-100: the guard judges the addresses this returns, so it must see every one.
	require.Nil(t, lookupHost, "the server asks DNS")
	for _, host := range []string{"localhost", "127.0.0.1", "::1", "::ffff:10.0.0.1"} {
		want, err := net.DefaultResolver.LookupHost(t.Context(), host)
		require.NoError(t, err, host)
		got, err := lookupHostContext(t.Context(), host)
		require.NoError(t, err, host)
		// In any order: the guard judges all of them, and the system decides which comes first.
		assert.ElementsMatch(t, parsedIPs(want), parsedIPs(got), host)
	}
}

// parsedIPs writes every address one way, so that two spellings of it are equal.
func parsedIPs(addrs []string) []string {
	out := make([]string, 0, len(addrs))
	for _, addr := range addrs {
		out = append(out, net.ParseIP(addr).String())
	}
	return out
}
