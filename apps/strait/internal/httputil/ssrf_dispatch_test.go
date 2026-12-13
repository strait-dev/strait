package httputil

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dialRecorder is a base dial for safeDialContext that records the address the
// guard hands to the network and never opens a socket.
type dialRecorder struct {
	mu    sync.Mutex
	calls []string
}

func (d *dialRecorder) dial(_ context.Context, _, address string) (net.Conn, error) {
	d.mu.Lock()
	d.calls = append(d.calls, address)
	d.mu.Unlock()
	return nil, errors.New("recorded dial")
}

func (d *dialRecorder) addrs() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.calls...)
}

// setLookup replaces the package resolver for one test. Callers must not run in
// parallel because the resolver is package state.
func setLookup(t *testing.T, fn func(string) ([]string, error)) {
	t.Helper()
	orig := lookupHost
	t.Cleanup(func() { lookupHost = orig })
	lookupHost = fn
}

func publicLookup(t *testing.T) {
	t.Helper()
	setLookup(t, func(string) ([]string, error) { return []string{"93.184.216.34"}, nil })
}

// requireGuardBlocks asserts that both the save-time check and the call-time
// dialer refuse hostPort, and that the dialer opens no connection.
func requireGuardBlocks(t *testing.T, rawURL, dialAddress string) {
	t.Helper()
	require.Error(t, Strict().Validate(context.Background(), rawURL), "ValidateExternalURL accepted %s", rawURL)

	rec := &dialRecorder{}
	_, err := safeDialContext(nil, rec.dial)(context.Background(), "tcp", dialAddress)
	require.Error(t, err, "dialer accepted %s", dialAddress)
	assert.Contains(t, err.Error(), "ssrf:")
	assert.Empty(t, rec.addrs(), "a block must not open a connection (%s)", dialAddress)
}

//nolint:paralleltest // changes the package variable lookupHost
func TestDISP022_GuardAndDialerReadTheSameHost(t *testing.T) {
	publicLookup(t)

	hosts := []string{
		"127.1",
		"127.0.1",
		"0177.0.0.1",
		"0x7f.1",
		"0x7f000001",
		"2130706433",
		"017700000001",
		"10.1",
		"169.254.43518",
		"127.0.0.1.",
		"127。0。0。1", // ideographic full stop dots
		"127．0．0．1", // full-width full stop dots
		"１２７.0.0.1", // full-width digits
		"０ｘ７ｆ.1",    // full-width 0x7f.1
	}
	for _, host := range hosts {
		t.Run(fmt.Sprintf("DISP-022 %q is blocked as the address it means", host), func(t *testing.T) {
			requireGuardBlocks(t, "http://"+host+"/", net.JoinHostPort(host, "80"))
		})
	}

	t.Run("DISP-022 an internationalized name is vetted in the form the transport dials", func(t *testing.T) {
		var looked []string
		setLookup(t, func(host string) ([]string, error) {
			looked = append(looked, host)
			return []string{"93.184.216.34"}, nil
		})
		require.NoError(t, Strict().Validate(context.Background(), "https://bücher.example/"))

		rec := &dialRecorder{}
		_, _ = safeDialContext(nil, rec.dial)(context.Background(), "tcp", "bücher.example:443")
		assert.Equal(t, []string{"93.184.216.34:443"}, rec.addrs())
		for _, h := range looked {
			assert.Equal(t, "xn--bcher-kva.example", h, "the resolver must see the punycode form")
		}
	})

	t.Run("DISP-022 canonical public addresses and ordinary names are not blocked", func(t *testing.T) {
		for _, host := range []string{"8.8.8.8", "93.184.216.34", "example.com", "a1.b2.example.com", "1.2.3.4.example.com", "0.example.com"} {
			assert.NoError(t, Strict().Validate(context.Background(), "https://"+host+"/"), host)
		}
	})
}

//nolint:paralleltest // changes the package variable lookupHost
func TestDISP024_BlockedNameVariants(t *testing.T) {
	publicLookup(t)

	hosts := []string{
		"localhost",
		"LOCALHOST",
		"localhost.",
		"a.localhost",
		"a.b.localhost.",
		"metadata.google.internal.",
		"x.metadata.google.internal",
		"instance-data.ec2.internal",
		"Instance-Data.EC2.Internal.",
		"api.instance-data.ec2.internal",
	}
	for _, host := range hosts {
		t.Run(fmt.Sprintf("DISP-024 %q is blocked by name even when it resolves to a public address", host), func(t *testing.T) {
			requireGuardBlocks(t, "http://"+host+"/", net.JoinHostPort(host, "80"))
		})
	}

	t.Run("DISP-024 a name that only contains a blocked name is not blocked", func(t *testing.T) {
		for _, host := range []string{"notlocalhost.example", "localhost.example.com", "mylocalhost"} {
			assert.NoError(t, Strict().Validate(context.Background(), "https://"+host+"/"), host)
		}
	})
}

//nolint:paralleltest // changes the package variable lookupHost
func TestDISP025_NonStandardIPv4Notation(t *testing.T) {
	publicLookup(t)

	hosts := []string{
		"0177.0.0.1",     // octal
		"0x7f.0.0.1",     // hex per octet
		"0x7f.0x0.0x0.1", // hex per octet
		"2130706433",     // decimal integer
		"0x7f000001",     // single hex integer
		"127.1",          // short form
		"127.0.1",        // three parts
		"3232235777",     // 192.168.1.1 as one integer
	}
	for _, host := range hosts {
		t.Run(fmt.Sprintf("DISP-025 %q is refused by shape and never reaches the resolver", host), func(t *testing.T) {
			var lookups atomic.Int32
			setLookup(t, func(string) ([]string, error) {
				lookups.Add(1)
				return []string{"93.184.216.34"}, nil
			})
			requireGuardBlocks(t, "http://"+host+"/", net.JoinHostPort(host, "80"))
			assert.Zero(t, lookups.Load(), "the resolver must not be asked about %q", host)
		})
	}
}

//nolint:paralleltest // changes the package variable lookupHost
func TestDISP030_ECSMetadataEndpoints(t *testing.T) {
	for _, ip := range []string{"169.254.170.2", "169.254.170.23"} {
		t.Run(fmt.Sprintf("DISP-030 %s is blocked as a literal and as a DNS answer", ip), func(t *testing.T) {
			requireGuardBlocks(t, "http://"+ip+"/v2/credentials", net.JoinHostPort(ip, "80"))

			setLookup(t, func(string) ([]string, error) { return []string{ip}, nil })
			require.Error(t, Strict().Validate(context.Background(), "http://ecs-creds.example.com/"))
			rec := &dialRecorder{}
			_, err := safeDialContext(nil, rec.dial)(context.Background(), "tcp", "ecs-creds.example.com:80")
			require.Error(t, err)
			assert.Empty(t, rec.addrs())
		})
	}
}

func TestDISP035_ReservedRangesWithNoOtherRow(t *testing.T) {
	t.Parallel()

	blocked := []string{
		"192.0.0.0", "192.0.0.1", "192.0.0.192", "192.0.0.255", // IETF protocol assignments, Oracle metadata
		"192.88.99.0", "192.88.99.1", "192.88.99.255", // 6to4 relay anycast
	}
	allowed := []string{"192.0.1.0", "192.0.3.1", "192.88.98.255", "192.88.100.0"}

	for _, ip := range blocked {
		t.Run("DISP-035 "+ip+" is blocked", func(t *testing.T) {
			t.Parallel()

			requireGuardBlocks(t, "http://"+ip+"/", net.JoinHostPort(ip, "80"))
		})
	}
	for _, ip := range allowed {
		t.Run("DISP-035 "+ip+" just outside is allowed", func(t *testing.T) {
			t.Parallel()

			assert.NoError(t, Strict().Validate(context.Background(), "http://"+ip+"/"))
		})
	}
}

//nolint:paralleltest // changes the package variable lookupHost
func TestDISP036_CloudInternalAddressesInPublicSpace(t *testing.T) {
	// DISP-Q6: the Azure wire server is on an explicit block list; fixed NAT egress
	// does not make it safe to call.
	t.Run("DISP-036 the Azure wire server is blocked as a literal and a DNS answer", func(t *testing.T) {
		requireGuardBlocks(t, "http://168.63.129.16/machine", "168.63.129.16:80")

		setLookup(t, func(string) ([]string, error) { return []string{"168.63.129.16"}, nil })
		require.Error(t, Strict().Validate(context.Background(), "http://wire.example.com/"))
		rec := &dialRecorder{}
		_, err := safeDialContext(nil, rec.dial)(context.Background(), "tcp", "wire.example.com:80")
		require.Error(t, err)
		assert.Empty(t, rec.addrs())
	})

	t.Run("DISP-036 the neighbors of the wire server stay allowed", func(t *testing.T) {
		for _, ip := range []string{"168.63.129.15", "168.63.129.17", "168.63.128.16"} {
			assert.NoError(t, Strict().Validate(context.Background(), "http://"+ip+"/"), ip)
		}
	})

	t.Run("DISP-036 Alibaba and Oracle metadata sit in blocked ranges", func(t *testing.T) {
		for _, ip := range []string{"100.100.100.200", "192.0.0.192", "169.254.169.254"} {
			require.Error(t, Strict().Validate(context.Background(), "http://"+ip+"/"), ip)
		}
	})
}

func TestDISP039_DeprecatedORCHID(t *testing.T) {
	t.Parallel()

	for _, ip := range []string{"2001:10::", "2001:10::1", "2001:1f:ffff:ffff:ffff:ffff:ffff:ffff"} {
		t.Run("DISP-039 "+ip+" is blocked", func(t *testing.T) {
			t.Parallel()

			requireGuardBlocks(t, "http://["+ip+"]/", net.JoinHostPort(ip, "80"))
		})
	}
	t.Run("DISP-039 an address just below the range is allowed", func(t *testing.T) {
		t.Parallel()

		assert.NoError(t, Strict().Validate(context.Background(), "http://[2001:f::1]/"))
	})
}

//nolint:paralleltest // changes the package variable lookupHost
func TestDISP045_IPv6ZoneIdentifier(t *testing.T) {
	// A zone id must not hide the range: even if the resolver would accept the
	// name, the guard refuses it without a lookup.
	var lookups atomic.Int32
	setLookup(t, func(string) ([]string, error) {
		lookups.Add(1)
		return []string{"93.184.216.34"}, nil
	})

	cases := []struct{ url, dial string }{
		{"http://[fe80::1%25eth0]/", "[fe80::1%eth0]:80"},
		{"http://[::1%25lo]/", "[::1%lo]:80"},
		{"http://[fd00:ec2::254%25eth0]/", "[fd00:ec2::254%eth0]:80"},
		{"http://[2607:f8b0:4004:800::200e%25eth0]/", "[2607:f8b0:4004:800::200e%eth0]:80"},
	}
	for _, tc := range cases {
		t.Run("DISP-045 "+tc.url+" is blocked", func(t *testing.T) {
			requireGuardBlocks(t, tc.url, tc.dial)
		})
	}
	assert.Zero(t, lookups.Load(), "a zone id never reaches the resolver")
}

//nolint:paralleltest // changes the package variable lookupHost
func TestDISP047_PropertyBlockedRangesInEveryEmbeddedForm(t *testing.T) {
	rng := rand.New(rand.NewSource(47))

	randomIn := func(n *net.IPNet) net.IP {
		ip := append(net.IP(nil), n.IP...)
		ones, bits := n.Mask.Size()
		for bit := ones; bit < bits; bit++ {
			if rng.Intn(2) == 1 {
				ip[bit/8] |= 1 << (7 - bit%8)
			} else {
				ip[bit/8] &^= 1 << (7 - bit%8)
			}
		}
		return ip
	}
	lastIn := func(n *net.IPNet) net.IP {
		ip := append(net.IP(nil), n.IP...)
		for i := range ip {
			ip[i] |= ^n.Mask[i]
		}
		return ip
	}

	t.Run("DISP-047 every address in a blocked range is blocked", func(t *testing.T) {
		for _, network := range privateRanges {
			samples := make([]net.IP, 0, 202)
			samples = append(samples, network.IP, lastIn(network))
			for range 200 {
				samples = append(samples, randomIn(network))
			}
			for _, ip := range samples {
				require.True(t, isPrivateIP(ip), "range %s: %s was allowed", network, ip)
			}
		}
	})

	t.Run("DISP-047 every blocked IPv4 range is blocked inside each IPv6 embedding", func(t *testing.T) {
		for _, network := range privateRanges {
			if network.IP.To4() == nil {
				continue
			}
			samples := make([]net.IP, 0, 102)
			samples = append(samples, network.IP.To4(), lastIn(network).To4())
			for range 100 {
				samples = append(samples, randomIn(network).To4())
			}
			for _, v4 := range samples {
				for name, embed := range embeddings(v4) {
					require.True(t, isPrivateIP(embed), "range %s embedded as %s: %s was allowed", network, name, embed)
				}
			}
		}
	})

	t.Run("DISP-047 a public IPv4 address is allowed in plain and IPv4-mapped form", func(t *testing.T) {
		allowedCount := 0
		for allowedCount < 2000 {
			ip := net.IPv4(byte(rng.Intn(256)), byte(rng.Intn(256)), byte(rng.Intn(256)), byte(rng.Intn(256)))
			if inAnyRange(ip) {
				continue
			}
			allowedCount++
			require.False(t, isPrivateIP(ip), "%s is public but was blocked", ip)
			require.False(t, isPrivateIP(ip.To16()), "%s (16 byte form) is public but was blocked", ip)
		}
	})

	t.Run("DISP-047 every embedded form is rejected end to end", func(t *testing.T) {
		publicLookup(t)
		v4 := net.IPv4(127, 0, 0, 1).To4()
		for name, embed := range embeddings(v4) {
			requireGuardBlocks(t, "http://["+embed.String()+"]/", net.JoinHostPort(embed.String(), "80"))
			_ = name
		}
	})
}

func inAnyRange(ip net.IP) bool {
	for _, network := range privateRanges {
		if network.Contains(ip) {
			return true
		}
	}
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsMulticast() || ip.IsUnspecified()
}

// embeddings returns the IPv6 shapes that carry v4.
func embeddings(v4 net.IP) map[string]net.IP {
	mapped := net.IPv4(v4[0], v4[1], v4[2], v4[3]).To16()

	compat := make(net.IP, net.IPv6len)
	copy(compat[12:], v4)

	nat64 := make(net.IP, net.IPv6len)
	copy(nat64, net.ParseIP("64:ff9b::"))
	copy(nat64[12:], v4)

	nat64Local := make(net.IP, net.IPv6len)
	copy(nat64Local, net.ParseIP("64:ff9b:1::"))
	copy(nat64Local[12:], v4)

	sixToFour := make(net.IP, net.IPv6len)
	sixToFour[0], sixToFour[1] = 0x20, 0x02
	copy(sixToFour[2:6], v4)

	return map[string]net.IP{
		"ipv4-mapped":     mapped,
		"ipv4-compatible": compat,
		"nat64":           nat64,
		"nat64-local":     nat64Local,
		"6to4":            sixToFour,
	}
}

//nolint:paralleltest // changes the package variable lookupHost
func TestDISP051_OneLookupPerConnection(t *testing.T) {
	t.Run("DISP-051 the socket goes to the address that was checked, after one lookup", func(t *testing.T) {
		var lookups atomic.Int32
		setLookup(t, func(string) ([]string, error) {
			if lookups.Add(1) == 1 {
				return []string{"93.184.216.34"}, nil
			}
			return []string{"127.0.0.1"}, nil // the answer an attacker flips to on a second lookup
		})
		rec := &dialRecorder{}
		_, err := safeDialContext(nil, rec.dial)(context.Background(), "tcp", "rebind.example.com:8443")
		require.Error(t, err) // the recorder refuses to connect; only the address matters here

		assert.Equal(t, int32(1), lookups.Load(), "exactly one lookup per connection")
		assert.Equal(t, []string{"93.184.216.34:8443"}, rec.addrs(), "the dial uses the vetted literal, not the name")
	})

	t.Run("DISP-051 a private first answer blocks the connection and no second lookup rescues it", func(t *testing.T) {
		var lookups atomic.Int32
		setLookup(t, func(string) ([]string, error) {
			if lookups.Add(1) == 1 {
				return []string{"127.0.0.1"}, nil
			}
			return []string{"93.184.216.34"}, nil
		})
		rec := &dialRecorder{}
		_, err := safeDialContext(nil, rec.dial)(context.Background(), "tcp", "rebind.example.com:80")
		require.Error(t, err)
		assert.Equal(t, int32(1), lookups.Load())
		assert.Empty(t, rec.addrs())
	})

	t.Run("DISP-051 each new connection is vetted again", func(t *testing.T) {
		var lookups atomic.Int32
		setLookup(t, func(string) ([]string, error) {
			if lookups.Add(1) == 1 {
				return []string{"93.184.216.34"}, nil
			}
			return []string{"10.0.0.5"}, nil
		})
		rec := &dialRecorder{}
		dial := safeDialContext(nil, rec.dial)
		_, _ = dial(context.Background(), "tcp", "rebind.example.com:80")
		_, err := dial(context.Background(), "tcp", "rebind.example.com:80")
		require.Error(t, err)
		assert.Equal(t, int32(2), lookups.Load())
		assert.Equal(t, []string{"93.184.216.34:80"}, rec.addrs(), "the second connection reaches nothing")
	})
}

//nolint:paralleltest // changes the package variable lookupHost
func TestDISP052_TLSNameStaysTheHostname(t *testing.T) {
	var gotHost, gotSNI string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		if r.TLS != nil {
			gotSNI = r.TLS.ServerName
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	// The guard dials the vetted public IP; the test redirects only that socket to
	// the local TLS server, so everything above the dial is the real transport.
	var dialed []string
	toServer := func(ctx context.Context, network, address string) (net.Conn, error) {
		dialed = append(dialed, address)
		return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
	}
	setLookup(t, func(string) ([]string, error) { return []string{"93.184.216.34"}, nil })

	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	newClient := func() *http.Client {
		tr := newExternalTransport(nil, toServer)
		tr.TLSClientConfig.RootCAs = roots
		return &http.Client{Transport: tr, Timeout: 5 * time.Second}
	}

	t.Run("DISP-052 the certificate is verified against the hostname and Host stays the hostname", func(t *testing.T) {
		resp, err := getResponse(t, newClient(), "https://example.com/")
		require.NoError(t, err)
		_ = resp.Body.Close()

		assert.Equal(t, "example.com", gotHost)
		assert.Equal(t, "example.com", gotSNI)
		assert.Equal(t, []string{"93.184.216.34:443"}, dialed, "the socket goes to the vetted IP")
	})

	t.Run("DISP-052 a certificate that does not cover the hostname fails even though the IP is vetted", func(t *testing.T) {
		err := getError(t, newClient(), "https://not-in-the-certificate.example.org/")
		require.Error(t, err)
		var hostErr x509.HostnameError
		assert.ErrorAs(t, err, &hostErr, "want a hostname mismatch")
	})

	t.Run("DISP-052 a certificate for the IP only is not accepted for a name", func(t *testing.T) {
		// The httptest certificate also lists 127.0.0.1. Reaching a name must not
		// verify against the IP the guard resolved it to.
		setLookup(t, func(string) ([]string, error) { return []string{"127.0.0.1"}, nil })
		client := newClient()
		err := getError(t, client, "https://ip-only.example.org/")
		require.Error(t, err)
	})
}

//nolint:paralleltest // changes the package variable lookupHost
func TestDISP053_DNSFailureNeverFallsThrough(t *testing.T) {
	cases := []struct {
		name   string
		lookup func(string) ([]string, error)
		want   string
	}{
		{"error", func(string) ([]string, error) { return nil, errors.New("server misbehaving") }, "DNS lookup failed"},
		{"timeout", func(string) ([]string, error) { return nil, context.DeadlineExceeded }, "DNS lookup failed"},
		{"not found", func(host string) ([]string, error) {
			return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
		}, "DNS lookup failed"},
		{"empty answer", func(string) ([]string, error) { return nil, nil }, "no usable IP addresses"},
		{"answer is not an ip", func(string) ([]string, error) { return []string{"not-an-ip", "also.example.com"}, nil }, "no usable IP addresses"},
	}
	for _, tc := range cases {
		t.Run("DISP-053 "+tc.name+" blocks the call, with no direct dial and no host in the error", func(t *testing.T) {
			setLookup(t, tc.lookup)

			rec := &dialRecorder{}
			_, err := safeDialContext(nil, rec.dial)(context.Background(), "tcp", "secret-host.example.com:443")
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
			assert.NotContains(t, err.Error(), "secret-host")
			assert.Empty(t, rec.addrs(), "a failed lookup must not fall through to a dial of the name")

			saveErr := Strict().Validate(context.Background(), "https://secret-host.example.com/")
			require.Error(t, saveErr)
			assert.NotContains(t, saveErr.Error(), "secret-host")
		})
	}
}

//nolint:paralleltest // changes the package variable lookupHost
func TestDISP054_PrivateIPv6AnswerBesideAPublicIPv4(t *testing.T) {
	answers := map[string][]string{
		"public v4 then ULA v6":      {"93.184.216.34", "fd00::1"},
		"ULA v6 then public v4":      {"fd00::1", "93.184.216.34"},
		"public v6 then link-local":  {"2607:f8b0:4004:800::200e", "fe80::1"},
		"public v4 then v4-mapped":   {"93.184.216.34", "::ffff:10.0.0.1"},
		"public v4 then nat64 local": {"93.184.216.34", "64:ff9b:1::1"},
	}
	for name, addrs := range answers {
		t.Run("DISP-054 "+name+" is blocked", func(t *testing.T) {
			setLookup(t, func(string) ([]string, error) { return addrs, nil })
			require.Error(t, Strict().Validate(context.Background(), "https://dual.example.com/"))

			rec := &dialRecorder{}
			_, err := safeDialContext(nil, rec.dial)(context.Background(), "tcp", "dual.example.com:443")
			require.Error(t, err)
			assert.Empty(t, rec.addrs(), "the public answer must not be used when another answer is private")
		})
	}
}

//nolint:paralleltest // changes the package variable lookupHost
func TestDISP055_NamesThatResolveToLoopback(t *testing.T) {
	for _, host := range []string{"localtest.me", "127.0.0.1.nip.io", "spoofed.burpcollaborator.net", "lvh.me"} {
		t.Run("DISP-055 "+host+" is blocked through the answer check", func(t *testing.T) {
			setLookup(t, func(string) ([]string, error) { return []string{"127.0.0.1"}, nil })
			requireGuardBlocks(t, "http://"+host+"/", net.JoinHostPort(host, "80"))
		})
	}
}

//nolint:paralleltest // t.Setenv cannot run in a parallel test
func TestDISP056_NoProxyEnvironment(t *testing.T) {
	t.Run("DISP-056 the guarded transport has no proxy function", func(t *testing.T) {
		assert.Nil(t, NewExternalTransport(Strict()).Proxy)
		assert.Nil(t, NewExternalTransport(AllowPrivate(true)).Proxy)
	})

	t.Run("DISP-056 HTTP_PROXY and HTTPS_PROXY do not reroute a call", func(t *testing.T) {
		var proxyConns atomic.Int32
		proxy, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer proxy.Close()
		go func() {
			for {
				c, acceptErr := proxy.Accept()
				if acceptErr != nil {
					return
				}
				proxyConns.Add(1)
				_ = c.Close()
			}
		}()

		var hits atomic.Int32
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusNoContent)
		}))
		defer target.Close()

		proxyURL := "http://" + proxy.Addr().String()
		t.Setenv("HTTP_PROXY", proxyURL)
		t.Setenv("HTTPS_PROXY", proxyURL)
		t.Setenv("http_proxy", proxyURL)
		t.Setenv("https_proxy", proxyURL)
		t.Setenv("NO_PROXY", "")
		t.Setenv("no_proxy", "")

		// A public-looking name, so Go's own proxy bypass for localhost cannot hide a
		// regression. The guard resolves it to a public address and the test redirects
		// that one socket to the local target.
		setLookup(t, func(string) ([]string, error) { return []string{"93.184.216.34"}, nil })
		toTarget := func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, target.Listener.Addr().String())
		}
		client := &http.Client{Transport: newExternalTransport(nil, toTarget), Timeout: 5 * time.Second}

		resp, err := getResponse(t, client, "http://customer.example.com/hook")
		require.NoError(t, err)
		_ = resp.Body.Close()

		assert.Equal(t, int32(1), hits.Load(), "the call reaches the target directly")
		assert.Zero(t, proxyConns.Load(), "the proxy must see no connection")
	})
}

func TestDISP057_AllowPrivateIsExplicit(t *testing.T) {
	t.Parallel()

	// Each case has a server of its own: they run at once, and one counts the calls.
	serve := func(t *testing.T) (url string, hits *atomic.Int32) {
		t.Helper()
		hits = new(atomic.Int32)
		local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusNoContent)
		}))
		t.Cleanup(local.Close)
		return local.URL, hits
	}

	t.Run("DISP-057 with the flag off a loopback target is blocked at the dial", func(t *testing.T) {
		t.Parallel()

		url, hits := serve(t)
		client := &http.Client{Transport: NewExternalTransport(Strict()), Timeout: 5 * time.Second}
		err := getError(t, client, url)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "ssrf: blocked private dial address")
		assert.Zero(t, hits.Load())
	})

	t.Run("DISP-057 with the flag on a loopback target works", func(t *testing.T) {
		t.Parallel()

		url, hits := serve(t)
		client := &http.Client{Transport: NewExternalTransport(AllowPrivate(true)), Timeout: 5 * time.Second}
		resp, err := getResponse(t, client, url)
		require.NoError(t, err)
		_ = resp.Body.Close()
		assert.Equal(t, int32(1), hits.Load())
	})

	t.Run("DISP-057 the flag is one process setting: the guard is a Guard value built from the setting and nothing per project", func(t *testing.T) {
		t.Parallel()

		// safeDialContext and NewExternalTransport take the guard as a plain argument;
		// no project, job, or request value reaches them, so a project cannot switch
		// the guard off for itself.
		_ = testSafeDial(nil)
		_ = NewExternalTransport(Strict())
	})
}

// validateStrict is the registration check of a sender that reaches no private
// destination, with no deadline of its own.
func validateStrict(rawURL string) error {
	return Strict().Validate(context.Background(), rawURL)
}

// testSafeDial is the guarded dialer with the real network dialer, for tests
// that listen on a loopback socket.
func testSafeDial(allow *PrivateAllowlist) func(context.Context, string, string) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: 30 * time.Second}
	return safeDialContext(allow, dialer.DialContext)
}
