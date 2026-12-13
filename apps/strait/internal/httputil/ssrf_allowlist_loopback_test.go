package httputil

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// listenerAccepts reports whether a connection reached ln within a short wait.
func listenerAccepts(t *testing.T, ln net.Listener) <-chan struct{} {
	t.Helper()
	accepted := make(chan struct{}, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		_ = conn.Close()
		accepted <- struct{}{}
	}()
	return accepted
}

//nolint:paralleltest // changes the package variable lookupHost
func TestEVT277_UnspecifiedAddressIsNeverDialable(t *testing.T) {
	named := mustAllowlist(t, "collector.internal")

	t.Run("EVT-277 a listed name that resolves to the unspecified address never reaches a listener on loopback", func(t *testing.T) {
		ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "[::1]:0")
		if err != nil {
			t.Skipf("no IPv6 loopback in this environment: %v", err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		accepted := listenerAccepts(t, ln)
		_, port, err := net.SplitHostPort(ln.Addr().String())
		require.NoError(t, err)

		setLookup(t, func(string) ([]string, error) { return []string{"::"}, nil })
		require.Error(t, Allowing(named).Validate(context.Background(), "http://collector.internal/push"))

		dialer := &net.Dialer{Timeout: time.Second}
		dial := safeDialContext(named, dialer.DialContext)
		conn, err := dial(context.Background(), "tcp", net.JoinHostPort("collector.internal", port))
		if conn != nil {
			_ = conn.Close()
		}
		require.ErrorIs(t, err, errResolvedPrivate, "the unspecified address is refused before any dial")
		select {
		case <-accepted:
			t.Fatal("the listener on [::1] received a connection through a listed name")
		case <-time.After(100 * time.Millisecond):
		}
	})

	t.Run("EVT-277 neither unspecified spelling is dialed or registered, listed or not", func(t *testing.T) {
		everything := mustAllowlist(t, "collector.internal", "0.0.0.0/0", "::/0")
		for _, answer := range []string{"::", "0.0.0.0", "0:0:0:0:0:0:0:0"} {
			setLookup(t, func(string) ([]string, error) { return []string{answer}, nil })
			for _, allow := range []*PrivateAllowlist{named, everything} {
				rec := &dialRecorder{}
				_, err := safeDialContext(allow, rec.dial)(context.Background(), "tcp", "collector.internal:3100")
				require.ErrorIs(t, err, errResolvedPrivate, answer)
				assert.Empty(t, rec.addrs(), answer)
				require.Error(t, Allowing(allow).Validate(context.Background(), "http://collector.internal/push"), answer)
			}
		}
		for _, address := range []string{"[::]:3100", "0.0.0.0:3100"} {
			rec := &dialRecorder{}
			_, err := safeDialContext(everything, rec.dial)(context.Background(), "tcp", address)
			require.Error(t, err, address)
			assert.Empty(t, rec.addrs(), address)
		}
	})
}

//nolint:paralleltest // changes the package variable lookupHost
func TestEVT278_ListedNameNeverReachesLoopbackThroughAnEmbeddedForm(t *testing.T) {
	loopbackForms := []string{
		"::127.0.0.1",       // IPv4-compatible
		"::ffff:127.0.0.1",  // IPv4-mapped
		"64:ff9b::7f00:1",   // NAT64 well-known prefix
		"64:ff9b:1::7f00:1", // NAT64 local-use prefix
		"2002:7f00:1::",     // 6to4
		"2002:7f00:1::1",    // 6to4 with an interface id
		"::ffff:127.0.0.2",  // IPv4-mapped, elsewhere in 127.0.0.0/8
		"::ffff:0:7f00:1",   // IPv4-translated (SIIT)
		"::1",               // IPv6 loopback
	}

	t.Run("EVT-278 a listed name resolving to a loopback form is refused", func(t *testing.T) {
		named := mustAllowlist(t, "collector.internal")
		for _, answer := range loopbackForms {
			setLookup(t, func(string) ([]string, error) { return []string{answer}, nil })
			rec := &dialRecorder{}
			_, err := safeDialContext(named, rec.dial)(context.Background(), "tcp", "collector.internal:3100")
			require.ErrorIs(t, err, errResolvedPrivate, answer)
			assert.Empty(t, rec.addrs(), answer)
			require.Error(t, Allowing(named).Validate(context.Background(), "http://collector.internal/push"), answer)
		}
	})

	t.Run("EVT-278 a listed name reaches a non-loopback private answer in the same forms", func(t *testing.T) {
		named := mustAllowlist(t, "collector.internal")
		for answer, want := range map[string]string{
			"::ffff:10.20.4.5": "10.20.4.5:3100",
			"2002:0a14:0405::": "[2002:a14:405::]:3100",
		} {
			setLookup(t, func(string) ([]string, error) { return []string{answer}, nil })
			rec := &dialRecorder{}
			_, err := safeDialContext(named, rec.dial)(context.Background(), "tcp", "collector.internal:3100")
			require.EqualError(t, err, "recorded dial", answer)
			assert.Equal(t, []string{want}, rec.addrs(), answer)
		}
	})

	t.Run("EVT-278 an IPv4 loopback range alone does not open the IPv6 forms of loopback", func(t *testing.T) {
		named := mustAllowlist(t, "collector.internal", "127.0.0.0/8")
		for _, answer := range []string{"::127.0.0.1", "64:ff9b::7f00:1", "2002:7f00:1::", "::1"} {
			setLookup(t, func(string) ([]string, error) { return []string{answer}, nil })
			rec := &dialRecorder{}
			_, err := safeDialContext(named, rec.dial)(context.Background(), "tcp", "collector.internal:3100")
			require.ErrorIs(t, err, errResolvedPrivate, answer)
			assert.Empty(t, rec.addrs(), answer)
		}
	})

	t.Run("EVT-278 an operator who lists the loopback form itself reaches it", func(t *testing.T) {
		explicit := mustAllowlist(t, "collector.internal", "::127.0.0.1/128", "2002:7f00:1::/48", "64:ff9b::7f00:1/128")
		for answer, want := range map[string]string{
			"::127.0.0.1":     "[::7f00:1]:3100",
			"2002:7f00:1::":   "[2002:7f00:1::]:3100",
			"64:ff9b::7f00:1": "[64:ff9b::7f00:1]:3100",
		} {
			setLookup(t, func(string) ([]string, error) { return []string{answer}, nil })
			rec := &dialRecorder{}
			_, err := safeDialContext(explicit, rec.dial)(context.Background(), "tcp", "collector.internal:3100")
			require.EqualError(t, err, "recorded dial", answer)
			assert.Equal(t, []string{want}, rec.addrs(), answer)
		}
	})
}
