package httputil

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sweepAddressClasses is every address class a customer URL must never reach,
// one literal per class. Each is refused at create time (ValidateExternalURL)
// and at call time (SafeDialContext).
var sweepAddressClasses = []struct {
	class string
	host  string
}{
	{"loopback v4", "127.0.0.1"},
	{"loopback v4 high", "127.255.255.254"},
	{"loopback v6", "[::1]"},
	{"private 10/8", "10.1.2.3"},
	{"private 172.16/12", "172.20.0.9"},
	{"private 192.168/16", "192.168.10.10"},
	{"unique local v6", "[fd12:3456:789a::1]"},
	{"link-local v4", "169.254.10.10"},
	{"link-local v6", "[fe80::1]"},
	{"cloud metadata", "169.254.169.254"},
	{"cloud metadata ipv4-mapped", "[::ffff:169.254.169.254]"},
	{"cloud metadata nat64", "[64:ff9b::a9fe:a9fe]"},
	{"cloud metadata 6to4", "[2002:a9fe:a9fe::]"},
	{"cloud metadata ipv4-compatible", "[::169.254.169.254]"},
	{"carrier-grade nat low", "100.64.0.1"},
	{"carrier-grade nat high", "100.127.255.254"},
	{"unspecified", "0.0.0.0"},
	{"multicast", "224.0.0.251"},
	{"broadcast", "255.255.255.255"},
}

func withSweepDNS(t *testing.T, answers map[string][]string) {
	t.Helper()
	restore := SetLookupHostForTest(func(host string) ([]string, error) {
		if a, ok := answers[host]; ok {
			return a, nil
		}
		return nil, fmt.Errorf("no such host")
	})
	t.Cleanup(restore)
}

func TestSecuritySweepAddressClasses(t *testing.T) {
	withSweepDNS(t, nil)

	for _, ac := range sweepAddressClasses {
		id := "SEC-017"
		switch {
		case strings.Contains(ac.class, "metadata"):
			id = "SEC-018"
		case strings.Contains(ac.class, "carrier"):
			id = "SEC-019"
		}
		t.Run(id+" "+ac.class+" is refused at create time", func(t *testing.T) {
			for _, scheme := range []string{"http", "https"} {
				err := ValidateExternalURL(scheme + "://" + ac.host + "/hook")
				assert.Error(t, err, "%s://%s was accepted", scheme, ac.host)
			}
		})
		t.Run(id+" "+ac.class+" is refused at call time", func(t *testing.T) {
			host := strings.Trim(ac.host, "[]")
			_, err := SafeDialContext(false)(context.Background(), "tcp", net.JoinHostPort(host, "443"))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "ssrf:", "the refusal must come from the guard, not the network")
		})
	}

	t.Run("SEC-017 a public address is accepted by the same checks", func(t *testing.T) {
		require.NoError(t, ValidateExternalURL("https://93.184.216.34/hook"))
		require.NoError(t, ValidateExternalURL("https://[2606:2800:220:1:248:1893:25c8:1946]/hook"))
	})
}

func TestSecuritySweepEncodedHosts(t *testing.T) {
	// A resolver that would hand back a public answer for any name proves the
	// guard does not lean on DNS to refuse a spelled-out loopback or metadata
	// host.
	restore := SetLookupHostForTest(func(string) ([]string, error) { return []string{"93.184.216.34"}, nil })
	t.Cleanup(restore)

	hosts := []struct{ name, host string }{
		{"decimal loopback with leading zeros", "0177.0.0.1"},
		{"octal metadata", "0251.0376.0251.0376"},
		{"hex loopback", "0x7f.0.0.1"},
		{"hex metadata", "0xA9.0xFE.0xA9.0xFE"},
		{"localhost", "localhost"},
		{"localhost with trailing dot", "localhost."},
		{"localhost mixed case with trailing dot", "LocalHost."},
		{"gcp metadata with trailing dot", "metadata.google.internal."},
		{"ipv4-mapped ipv6 loopback", "[::ffff:127.0.0.1]"},
		{"ipv4-mapped ipv6 hex form", "[::ffff:7f00:1]"},
	}
	for _, h := range hosts {
		t.Run("SEC-022 "+h.name+" is refused", func(t *testing.T) {
			require.Error(t, ValidateExternalURL("http://"+h.host+"/"), "create time")
			_, err := SafeDialContext(false)(context.Background(), "tcp", net.JoinHostPort(strings.Trim(h.host, "[]"), "80"))
			assert.Error(t, err, "call time")
		})
	}

	t.Run("SEC-022 userinfo cannot hide the real host", func(t *testing.T) {
		for _, raw := range []string{
			"http://93.184.216.34@127.0.0.1/",
			"http://example.com:80@169.254.169.254/",
			"http://user:pass@localhost/",
			"http://127.0.0.1:80\\@example.com/",
		} {
			assert.Error(t, ValidateExternalURL(raw), "%s was accepted", raw)
		}
	})
}

func TestSecuritySweepDNSRebinding(t *testing.T) {
	t.Run("SEC-020 a name that turns private after create is refused at call time", func(t *testing.T) {
		var phase atomic.Int32
		restore := SetLookupHostForTest(func(host string) ([]string, error) {
			if host != "rebind.example" {
				return nil, errors.New("no such host")
			}
			if phase.Load() == 0 {
				return []string{"93.184.216.34"}, nil
			}
			return []string{"10.0.0.5"}, nil
		})
		t.Cleanup(restore)

		require.NoError(t, ValidateExternalURL("https://rebind.example/hook"), "public at create time")

		phase.Store(1)
		_, err := SafeDialContext(false)(context.Background(), "tcp", "rebind.example:443")
		require.Error(t, err, "private at call time")
		assert.Contains(t, err.Error(), "ssrf:")
		assert.NotContains(t, err.Error(), "10.0.0.5", "the refusal must not disclose the internal address")
	})

	t.Run("SEC-020 one public answer does not hide a private one", func(t *testing.T) {
		withSweepDNS(t, map[string][]string{"mixed.example": {"93.184.216.34", "169.254.169.254"}})
		require.Error(t, ValidateExternalURL("https://mixed.example/"))
		_, err := SafeDialContext(false)(context.Background(), "tcp", "mixed.example:443")
		assert.Error(t, err)
	})

	t.Run("SEC-020 the vetted address is the one dialed and DNS is asked once", func(t *testing.T) {
		var lookups atomic.Int32
		restore := SetLookupHostForTest(func(host string) ([]string, error) {
			lookups.Add(1)
			return []string{"93.184.216.34"}, nil
		})
		t.Cleanup(restore)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := SafeDialContext(false)(ctx, "tcp", "pinned.example:443")
		require.Error(t, err, "the sandbox has no route to the vetted address")
		assert.NotContains(t, err.Error(), "ssrf:", "a public answer passes the guard and reaches the dialer")
		assert.Equal(t, int32(1), lookups.Load(), "a second lookup would reopen the rebinding window")
		var opErr *net.OpError
		require.ErrorAs(t, err, &opErr)
		assert.Equal(t, "93.184.216.34:443", opErr.Addr.String(), "the dial must target the vetted IP literal, not the name")
	})
}

func TestSecuritySweepAllowPrivate(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	t.Cleanup(srv.Close)
	addr := strings.TrimPrefix(srv.URL, "http://")

	t.Run("SEC-029 the guard refuses a loopback target by default", func(t *testing.T) {
		_, err := SafeDialContext(false)(context.Background(), "tcp", addr)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "ssrf:")

		client := &http.Client{Transport: NewExternalTransport(false), Timeout: 2 * time.Second}
		resp, err := client.Get(srv.URL)
		if resp != nil {
			_ = resp.Body.Close()
		}
		require.Error(t, err, "the default transport must not reach a loopback server")
		assert.Contains(t, SanitizeHTTPClientError(err), "ssrf:")
	})

	t.Run("SEC-029 the dial path with the option set reaches a private target", func(t *testing.T) {
		conn, err := SafeDialContext(true)(context.Background(), "tcp", addr)
		require.NoError(t, err)
		_ = conn.Close()

		client := &http.Client{Transport: NewExternalTransport(true), Timeout: 2 * time.Second}
		resp, err := client.Get(srv.URL)
		require.NoError(t, err)
		defer resp.Body.Close()
		assert.Equal(t, http.StatusOK, resp.StatusCode)
	})

	t.Run("SEC-029 the option never relaxes create-time validation by itself", func(t *testing.T) {
		assert.Error(t, ValidateExternalURL(srv.URL), "ValidateExternalURL has no allow flag; callers choose to skip it")
	})
}
