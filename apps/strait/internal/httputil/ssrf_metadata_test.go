package httputil

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The addresses are written out here, not read from the package, so removing one
// from the guard fails a test.
var metadataTestV4 = []string{
	"169.254.169.254", // instance metadata: AWS, Azure, Google Cloud, Oracle, OpenStack, Akamai
	"169.254.170.2",   // AWS ECS task credentials and metadata
	"169.254.170.23",  // AWS EKS Pod Identity Agent
	"169.254.42.42",   // Scaleway instance metadata
	"169.254.0.1",     // first of link-local
	"169.254.255.254", // last of link-local
	"100.100.100.200", // Alibaba Cloud instance metadata
	"168.63.129.16",   // Azure wire server
	"192.0.0.192",     // Oracle Cloud Classic instance metadata
}

var metadataTestV6 = []string{
	"fd00:ec2::254",      // AWS IMDS
	"fd00:ec2::23",       // AWS EKS Pod Identity Agent
	"fd20:ce::254",       // Google Cloud metadata
	"fd00:c1::a9fe:a9fe", // Oracle Cloud metadata
	"fd00:a9fe:a9fe::1",  // Akamai (Linode) metadata
	"fd00:42::42",        // Scaleway metadata
	"fe80::a9fe:a9fe",    // OpenStack and Akamai metadata over link-local
	"fe80::1",            // link-local
	"febf:ffff::1",       // last block of fe80::/10
}

type metadataAddress struct{ name, ip string }

// metadataTestAddresses is every metadata address in every form that reaches it.
func metadataTestAddresses() []metadataAddress {
	var out []metadataAddress
	for _, v4 := range metadataTestV4 {
		b := net.ParseIP(v4).To4()
		hex := fmt.Sprintf("%x:%x", uint16(b[0])<<8|uint16(b[1]), uint16(b[2])<<8|uint16(b[3]))
		for form, ip := range map[string]string{
			"plain":                         v4,
			"IPv4-mapped":                   "::ffff:" + v4,
			"IPv4-compatible":               "::" + v4,
			"IPv4-translated":               "::ffff:0:" + hex,
			"NAT64":                         "64:ff9b::" + hex,
			"NAT64 local-use":               "64:ff9b:1::" + hex,
			"NAT64 local-use own /96":       "64:ff9b:1:fffe::" + hex,
			"NAT64 local-use /48 embedding": rfc6052(b, []byte{}, [4]int{6, 7, 9, 10}),
			"NAT64 local-use /56 embedding": rfc6052(b, []byte{0xab}, [4]int{7, 9, 10, 11}),
			"NAT64 local-use /64 embedding": rfc6052(b, []byte{0xab, 0xcd}, [4]int{9, 10, 11, 12}),
			"6to4":                          "2002:" + hex + "::1",
		} {
			out = append(out, metadataAddress{name: v4 + " " + form, ip: ip})
		}
	}
	for _, v6 := range metadataTestV6 {
		out = append(out, metadataAddress{name: v6, ip: v6})
	}
	return out
}

// rfc6052 writes v4 into 64:ff9b:1::/48 at the byte offsets RFC 6052 gives for a
// longer prefix, whose bytes after the /48 are subnet.
func rfc6052(v4, subnet []byte, offsets [4]int) string {
	ip := make(net.IP, net.IPv6len)
	copy(ip, []byte{0x00, 0x64, 0xff, 0x9b, 0x00, 0x01})
	copy(ip[6:], subnet)
	for i, at := range offsets {
		ip[at] = v4[i]
	}
	return ip.String()
}

type guardMode struct {
	name  string
	guard Guard
}

// guardModes is every policy a sender can hold, with operator lists that try as
// hard as they can to open the metadata addresses: all of both families, and
// each address and metadata name listed itself.
func guardModes(t *testing.T) []guardMode {
	t.Helper()
	addresses := metadataTestAddresses()
	entries := make([]string, 0, len(addresses)+3)
	entries = append(entries, "metadata.google.internal", "instance-data.ec2.internal", "imds.corp.example")
	for _, a := range addresses {
		entries = append(entries, a.ip)
	}
	return []guardMode{
		{name: "strict", guard: Strict()},
		{name: "allow private", guard: AllowPrivate(true)},
		{name: "list of every range", guard: Allowing(mustAllowlist(t, "0.0.0.0/0", "::/0", "imds.corp.example"))},
		{name: "list of each address", guard: Allowing(mustAllowlist(t, entries...))},
	}
}

func literalURL(ip string) string {
	return "http://" + net.JoinHostPort(ip, "80") + "/latest/meta-data/"
}

//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestSEC086_MetadataLiteralIsRefusedAtRegistrationInEveryMode(t *testing.T) {
	setLookup(t, func(string) ([]string, error) { return nil, errors.New("a literal needs no lookup") })
	for _, mode := range guardModes(t) {
		t.Run("SEC-086 "+mode.name, func(t *testing.T) {
			for _, a := range metadataTestAddresses() {
				viaList, err := mode.guard.ValidateViaList(context.Background(), literalURL(a.ip))
				require.ErrorContains(t, err, "must not point", a.name)
				assert.False(t, viaList, a.name)
				assert.Error(t, mode.guard.ValidateHTTPS(context.Background(), "https://"+net.JoinHostPort(a.ip, "443")), a.name)
			}
		})
	}
}

//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestSEC087_MetadataLiteralIsNeverDialedInAnyMode(t *testing.T) {
	setLookup(t, func(string) ([]string, error) { return nil, errors.New("a literal needs no lookup") })
	for _, mode := range guardModes(t) {
		t.Run("SEC-087 "+mode.name, func(t *testing.T) {
			for _, a := range metadataTestAddresses() {
				rec := &dialRecorder{}
				dial := newExternalTransport(mode.guard.allow, rec.dial).DialContext
				_, err := dial(context.Background(), "tcp", net.JoinHostPort(a.ip, "80"))
				require.ErrorContains(t, err, "ssrf: blocked", a.name)
				assert.Empty(t, rec.addrs(), a.name)
			}
		})
	}

	t.Run("SEC-087 a zone id does not hide a link-local literal", func(t *testing.T) {
		for _, mode := range guardModes(t) {
			rec := &dialRecorder{}
			_, err := safeDialContext(mode.guard.allow, rec.dial)(context.Background(), "tcp", "[fe80::a9fe:a9fe%eth0]:80")
			require.ErrorContains(t, err, "ssrf:", mode.name)
			assert.Empty(t, rec.addrs(), mode.name)
			assert.Error(t, mode.guard.Validate(context.Background(), "http://[fe80::a9fe:a9fe%25eth0]/"), mode.name)
		}
	})
}

// refusedByName asserts that a name with these answers is refused when it is
// saved and when it is dialed, and that no answer is connected to.
func refusedByName(t *testing.T, mode guardMode, answers []string, what string) {
	t.Helper()
	setLookup(t, func(string) ([]string, error) { return answers, nil })
	require.Error(t, mode.guard.Validate(context.Background(), "http://imds.corp.example/latest"), "registration: %s", what)

	rec := &dialRecorder{}
	_, err := safeDialContext(mode.guard.allow, rec.dial)(context.Background(), "tcp", "imds.corp.example:80")
	require.ErrorContains(t, err, "ssrf:", "dial: %s", what)
	assert.Empty(t, rec.addrs(), "dial: %s", what)
}

//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestSEC088_NameResolvingToMetadataIsRefusedInEveryMode(t *testing.T) {
	// Each partner is an answer at least one mode would dial on its own.
	partners := []string{"93.184.216.34", "10.0.0.5", "127.0.0.1"}

	for _, mode := range guardModes(t) {
		t.Run("SEC-088 "+mode.name+" the only answer", func(t *testing.T) {
			for _, a := range metadataTestAddresses() {
				refusedByName(t, mode, []string{a.ip}, a.name)
			}
		})
		t.Run("SEC-088 "+mode.name+" one answer among others", func(t *testing.T) {
			for _, a := range metadataTestAddresses() {
				for _, partner := range partners {
					refusedByName(t, mode, []string{partner, a.ip}, partner+" then "+a.name)
					refusedByName(t, mode, []string{a.ip, partner}, a.name+" then "+partner)
				}
			}
		})
		t.Run("SEC-088 "+mode.name+" an answer with a zone id", func(t *testing.T) {
			refusedByName(t, mode, []string{"93.184.216.34", "fe80::a9fe:a9fe%eth0"}, "zoned link-local")
		})
		t.Run("SEC-088 "+mode.name+" the name changes to metadata after it was saved", func(t *testing.T) {
			var saved atomic.Bool
			setLookup(t, func(string) ([]string, error) {
				if saved.Load() {
					return []string{"169.254.169.254"}, nil
				}
				return []string{"93.184.216.34"}, nil
			})
			require.NoError(t, mode.guard.Validate(context.Background(), "http://imds.corp.example/latest"))
			saved.Store(true)

			rec := &dialRecorder{}
			_, err := safeDialContext(mode.guard.allow, rec.dial)(context.Background(), "tcp", "imds.corp.example:80")
			require.ErrorContains(t, err, "ssrf:")
			assert.Empty(t, rec.addrs())
		})
	}
}

//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestSEC089_MetadataNamesAreRefusedInEveryMode(t *testing.T) {
	// The answer is public, so only the name can refuse these.
	publicLookup(t)

	for _, mode := range guardModes(t) {
		t.Run("SEC-089 "+mode.name, func(t *testing.T) {
			for _, host := range []string{
				"metadata.google.internal", "METADATA.Google.Internal.", "a.metadata.google.internal",
				"instance-data.ec2.internal", "instance-data.ec2.internal.", "x.instance-data.ec2.internal",
			} {
				require.Error(t, mode.guard.Validate(context.Background(), "http://"+host+"/computeMetadata/v1/"), host)
				rec := &dialRecorder{}
				_, err := safeDialContext(mode.guard.allow, rec.dial)(context.Background(), "tcp", host+":80")
				require.ErrorContains(t, err, "ssrf: blocked internal host", host)
				assert.Empty(t, rec.addrs(), host)
			}
		})
	}
}

//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestSEC090_AllowPrivateStillReachesEveryOtherDestination(t *testing.T) {
	open := AllowPrivate(true)

	t.Run("SEC-090 every other private, special and public address is saved and dialed", func(t *testing.T) {
		setLookup(t, func(string) ([]string, error) { return nil, errors.New("a literal needs no lookup") })
		for _, ip := range []string{
			"127.0.0.1", "::1", "10.0.0.1", "172.16.0.1", "192.168.1.1", "100.64.0.1", "fd12::1", "fec0::1", "0.0.0.0",
			// Neighbors of the refused addresses and ranges.
			"169.253.255.255", "169.255.0.0", "100.100.100.201", "168.63.129.17", "192.0.0.193",
			"fd00:ec2::253", "fd00:42::43",
			// Private IPv4 carried by the same IPv6 forms.
			"::ffff:10.0.0.1", "64:ff9b::a00:1", "64:ff9b:1::a00:1", "64:ff9b:1:fffe::a00:1", "2002:a00:1::1",
			// Public destinations keep any port.
			"93.184.216.34", "2606:2800:220:1:248:1893:25c8:1946",
		} {
			viaList, err := open.ValidateViaList(context.Background(), literalURL(ip))
			require.NoError(t, err, ip)
			assert.True(t, viaList, "no port list applies: %s", ip)

			rec := &dialRecorder{}
			_, err = safeDialContext(open.allow, rec.dial)(context.Background(), "tcp", net.JoinHostPort(ip, "25"))
			require.EqualError(t, err, "recorded dial", ip)
			assert.Equal(t, []string{net.JoinHostPort(net.ParseIP(ip).String(), "25")}, rec.addrs(), ip)
		}
	})

	t.Run("SEC-090 a name is dialed at the address that was checked, on any port", func(t *testing.T) {
		var lookups atomic.Int32
		setLookup(t, func(string) ([]string, error) { lookups.Add(1); return []string{"93.184.216.34"}, nil })
		rec := &dialRecorder{}
		_, err := safeDialContext(open.allow, rec.dial)(context.Background(), "tcp", "service.corp.example:25")
		require.EqualError(t, err, "recorded dial")
		assert.Equal(t, []string{"93.184.216.34:25"}, rec.addrs())
		assert.Equal(t, int32(1), lookups.Load())
	})

	t.Run("SEC-090 every answer of a name is tried until one connects", func(t *testing.T) {
		setLookup(t, func(string) ([]string, error) { return []string{"::1", "10.0.0.1", "127.0.0.1"}, nil })
		var tried []string
		var shares []time.Duration
		client, server := net.Pipe()
		t.Cleanup(func() { _, _ = client.Close(), server.Close() })
		dial := safeDialContext(open.allow, func(ctx context.Context, _, address string) (net.Conn, error) {
			tried = append(tried, address)
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			shares = append(shares, time.Until(deadline))
			if address != "127.0.0.1:80" {
				return nil, errors.New("connection refused")
			}
			return client, nil
		})

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := dial(ctx, "tcp", "service.corp.example:80")
		require.NoError(t, err)
		assert.Same(t, client, conn)
		assert.Equal(t, []string{"[::1]:80", "10.0.0.1:80", "127.0.0.1:80"}, tried)
		assert.LessOrEqual(t, shares[0], 10*time.Second, "an address that never answers does not use all the time")
		assert.Greater(t, shares[2], 25*time.Second, "the last address gets what is left")
	})

	t.Run("SEC-090 the first error is returned when no answer connects", func(t *testing.T) {
		setLookup(t, func(string) ([]string, error) { return []string{"10.0.0.1", "10.0.0.2"}, nil })
		var attempts int
		dial := safeDialContext(open.allow, func(context.Context, string, string) (net.Conn, error) {
			attempts++
			return nil, fmt.Errorf("attempt %d", attempts)
		})
		_, err := dial(context.Background(), "tcp", "service.corp.example:80")
		require.EqualError(t, err, "attempt 1")
		assert.Equal(t, 2, attempts)
	})

	t.Run("SEC-090 a canceled call stops trying answers", func(t *testing.T) {
		setLookup(t, func(string) ([]string, error) { return []string{"10.0.0.1", "10.0.0.2"}, nil })
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var attempts int
		dial := safeDialContext(open.allow, func(context.Context, string, string) (net.Conn, error) {
			attempts++
			cancel()
			return nil, context.Canceled
		})
		_, err := dial(ctx, "tcp", "service.corp.example:80")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, 1, attempts)
	})

	t.Run("SEC-090 a name that does not resolve is saved and is not dialed", func(t *testing.T) {
		setLookup(t, func(string) ([]string, error) { return nil, errors.New("no such host") })
		require.NoError(t, open.Validate(context.Background(), "http://not-yet.corp.example/"))
		rec := &dialRecorder{}
		_, err := safeDialContext(open.allow, rec.dial)(context.Background(), "tcp", "not-yet.corp.example:80")
		require.EqualError(t, err, "ssrf: DNS lookup failed", "the same retryable error every guard gives")
		assert.Empty(t, rec.addrs())
	})

	t.Run("SEC-090 localhost reaches a server that listens on IPv4 only", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
		t.Cleanup(srv.Close)
		u, err := url.Parse(srv.URL)
		require.NoError(t, err)
		setLookup(t, func(string) ([]string, error) { return []string{"::1", "127.0.0.1"}, nil })

		client := &http.Client{Transport: NewExternalTransport(open), Timeout: 5 * time.Second}
		resp, err := client.Get("http://localhost:" + u.Port())
		require.NoError(t, err)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusNoContent, resp.StatusCode)
	})
}
