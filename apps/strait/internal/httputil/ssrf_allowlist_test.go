package httputil

import (
	"context"
	"net"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustAllowlist(t *testing.T, entries ...string) *PrivateAllowlist {
	t.Helper()
	allow, err := ParsePrivateAllowlist(entries)
	require.NoError(t, err)
	return allow
}

func TestEVT275_ParsePrivateAllowlist(t *testing.T) {
	t.Parallel()

	t.Run("EVT-275 no entries is no list", func(t *testing.T) {
		t.Parallel()

		for _, entries := range [][]string{nil, {}, {"", "  "}} {
			allow, err := ParsePrivateAllowlist(entries)
			require.NoError(t, err)
			assert.Nil(t, allow)
			assert.True(t, allow.IsEmpty())
		}
	})

	t.Run("EVT-275 hosts, addresses, and ranges parse", func(t *testing.T) {
		t.Parallel()

		allow := mustAllowlist(t, " 10.20.0.0/16 ", "192.168.1.9", "fd12::/64", "Loki.Internal.", "collector_1")
		assert.False(t, allow.IsEmpty())
		assert.True(t, allow.permitsName("loki.internal"), "a name is lower-cased and loses its trailing dot")
		assert.True(t, allow.permitsName("collector_1"))
		assert.False(t, allow.permitsName("sub.loki.internal"), "a subdomain is not listed")
	})

	t.Run("EVT-275 a typo fails instead of widening or narrowing the list", func(t *testing.T) {
		t.Parallel()

		for _, entry := range []string{
			"10.0.0.0/33", "10.0.0.0/", "*", "*.internal", "http://loki.internal", "loki.internal:3100",
			"loki internal", "user@loki.internal", "loki.internal/path", "0x7f.1", "2130706433", "..", ".a",
		} {
			_, err := ParsePrivateAllowlist([]string{"10.0.0.0/8", entry})
			require.Error(t, err, entry)
			assert.Contains(t, err.Error(), "private allowlist entry", entry)
		}
	})
}

//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestEVT271_ListedPrivateDestinationIsDialed(t *testing.T) {
	allow := mustAllowlist(t, "10.20.0.0/16", "192.168.1.9", "127.0.0.0/8", "fd12::/64")

	for name, address := range map[string]string{
		"a listed range":     "10.20.4.5:3100",
		"a listed address":   "192.168.1.9:8088",
		"loopback listed":    "127.0.0.1:9000",
		"a listed IPv6 CIDR": "[fd12::5]:9000",
	} {
		t.Run("EVT-271 dial "+name, func(t *testing.T) {
			rec := &dialRecorder{}
			dial := safeDialContext(allow, rec.dial)
			_, err := dial(context.Background(), "tcp", address)
			require.EqualError(t, err, "recorded dial", "the guard let the dial through")
			assert.Equal(t, []string{address}, rec.addrs())
		})
	}

	t.Run("EVT-271 registration accepts an IP literal in the list", func(t *testing.T) {
		viaList, err := Allowing(allow).ValidateViaList(context.Background(), "http://10.20.4.5:3100/push")
		require.NoError(t, err)
		assert.True(t, viaList, "the list admitted it, so a port list for public hosts need not apply")
	})

	t.Run("EVT-271 a public destination is not via the list", func(t *testing.T) {
		publicLookup(t)
		viaList, err := Allowing(allow).ValidateViaList(context.Background(), "https://example.com/logs")
		require.NoError(t, err)
		assert.False(t, viaList)
	})
}

func TestEVT272_UnlistedPrivateDestinationIsRefused(t *testing.T) {
	t.Parallel()

	allow := mustAllowlist(t, "10.20.0.0/16")

	for name, address := range map[string]string{
		"private outside the range": "10.21.0.1:3100",
		"another private block":     "192.168.1.9:3100",
		"loopback not listed":       "127.0.0.1:3100",
		"IPv4-mapped outside":       "[::ffff:10.21.0.1]:3100",
	} {
		t.Run("EVT-272 dial "+name, func(t *testing.T) {
			t.Parallel()

			rec := &dialRecorder{}
			dial := safeDialContext(allow, rec.dial)
			_, err := dial(context.Background(), "tcp", address)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "ssrf: blocked private dial address")
			assert.Empty(t, rec.addrs(), "nothing reached the network")
		})
	}

	t.Run("EVT-272 an empty list refuses what it always refused", func(t *testing.T) {
		t.Parallel()

		rec := &dialRecorder{}
		dial := safeDialContext(nil, rec.dial)
		_, err := dial(context.Background(), "tcp", "10.20.4.5:3100")
		require.Error(t, err)
		assert.Empty(t, rec.addrs())
		require.Error(t, Strict().Validate(context.Background(), "http://10.20.4.5:3100/push"))
	})

	t.Run("EVT-272 registration refuses an unlisted literal and localhost", func(t *testing.T) {
		t.Parallel()

		for _, u := range []string{"http://10.21.0.1/push", "http://127.0.0.1/push", "http://localhost/push"} {
			require.Error(t, Allowing(allow).Validate(context.Background(), u), u)
		}
	})
}

//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestEVT273_NameResolvingIntoListedRange(t *testing.T) {
	allow := mustAllowlist(t, "10.20.0.0/16")

	t.Run("EVT-273 a name whose private answer is listed is dialed at that answer", func(t *testing.T) {
		setLookup(t, func(string) ([]string, error) { return []string{"10.20.4.5"}, nil })
		require.NoError(t, Allowing(allow).Validate(context.Background(), "http://collector.corp.example/push"))

		rec := &dialRecorder{}
		dial := safeDialContext(allow, rec.dial)
		_, err := dial(context.Background(), "tcp", "collector.corp.example:3100")
		require.EqualError(t, err, "recorded dial")
		assert.Equal(t, []string{"10.20.4.5:3100"}, rec.addrs())
	})

	t.Run("EVT-273 a name with one unlisted private answer is refused", func(t *testing.T) {
		setLookup(t, func(string) ([]string, error) { return []string{"10.20.4.5", "10.99.0.1"}, nil })
		require.Error(t, Allowing(allow).Validate(context.Background(), "http://mixed.corp.example/push"))

		rec := &dialRecorder{}
		dial := safeDialContext(allow, rec.dial)
		_, err := dial(context.Background(), "tcp", "mixed.corp.example:3100")
		require.ErrorIs(t, err, errResolvedPrivate)
		assert.Empty(t, rec.addrs())
	})

	t.Run("EVT-273 DNS rebinding after registration is refused at dial time", func(t *testing.T) {
		var calls atomic.Int32
		setLookup(t, func(string) ([]string, error) {
			if calls.Add(1) == 1 {
				return []string{"10.20.4.5"}, nil
			}
			return []string{"10.99.0.1"}, nil
		})
		require.NoError(t, Allowing(allow).Validate(context.Background(), "http://rebind.corp.example/push"))

		rec := &dialRecorder{}
		dial := safeDialContext(allow, rec.dial)
		_, err := dial(context.Background(), "tcp", "rebind.corp.example:3100")
		require.ErrorIs(t, err, errResolvedPrivate)
		assert.Empty(t, rec.addrs(), "the second answer was never dialed")
	})

	t.Run("EVT-273 a name that rebinds to loopback is refused", func(t *testing.T) {
		setLookup(t, func(string) ([]string, error) { return []string{"127.0.0.1"}, nil })
		rec := &dialRecorder{}
		dial := safeDialContext(allow, rec.dial)
		_, err := dial(context.Background(), "tcp", "rebind.corp.example:3100")
		require.ErrorIs(t, err, errResolvedPrivate)
		assert.Empty(t, rec.addrs())
	})

	t.Run("EVT-273 a listed host name allows its private answers, an unlisted name does not", func(t *testing.T) {
		named := mustAllowlist(t, "loki.internal")
		setLookup(t, func(string) ([]string, error) { return []string{"10.77.0.2"}, nil })
		require.NoError(t, Allowing(named).Validate(context.Background(), "http://loki.internal/push"))
		require.Error(t, Allowing(named).Validate(context.Background(), "http://other.internal/push"))
		require.Error(t, Allowing(named).Validate(context.Background(), "http://sub.loki.internal/push"))
	})
}

//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestEVT276_ListedNameReachesLoopbackOnlyWhenLoopbackIsListed(t *testing.T) {
	setLookup(t, func(string) ([]string, error) { return []string{"127.0.0.1"}, nil })

	t.Run("EVT-276 a listed name that resolves to loopback is refused", func(t *testing.T) {
		named := mustAllowlist(t, "collector.internal")
		require.Error(t, Allowing(named).Validate(context.Background(), "http://collector.internal/push"))
		rec := &dialRecorder{}
		dial := safeDialContext(named, rec.dial)
		_, err := dial(context.Background(), "tcp", "collector.internal:3100")
		require.ErrorIs(t, err, errResolvedPrivate)
		assert.Empty(t, rec.addrs(), "loopback was never dialed")
	})

	t.Run("EVT-276 a listed name reaches loopback when a loopback range is listed too", func(t *testing.T) {
		named := mustAllowlist(t, "collector.internal", "127.0.0.1/32")
		require.NoError(t, Allowing(named).Validate(context.Background(), "http://collector.internal/push"))
		rec := &dialRecorder{}
		dial := safeDialContext(named, rec.dial)
		_, err := dial(context.Background(), "tcp", "collector.internal:3100")
		require.EqualError(t, err, "recorded dial", "the guard let the dial through")
		assert.Equal(t, []string{"127.0.0.1:3100"}, rec.addrs())
	})
}

//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestEVT274_ListNeverOpensMetadataAndStaysLocal(t *testing.T) {
	broad := mustAllowlist(t, "169.254.0.0/16", "10.0.0.0/8", "168.63.129.16", "fd00:ec2::254", "metadata.google.internal", "instance-data.ec2.internal", "fe80::/10")

	t.Run("EVT-274 metadata and link-local addresses stay refused though a listed range spans them", func(t *testing.T) {
		for _, address := range []string{
			"169.254.169.254:80", "168.63.129.16:80", "[fd00:ec2::254]:80", "[fe80::1]:80",
			"[::ffff:169.254.169.254]:80", "[64:ff9b::a9fe:a9fe]:80",
		} {
			rec := &dialRecorder{}
			dial := safeDialContext(broad, rec.dial)
			_, err := dial(context.Background(), "tcp", address)
			require.Error(t, err, address)
			assert.Empty(t, rec.addrs(), address)
		}
		for _, u := range []string{"http://169.254.169.254/latest/meta-data/", "http://168.63.129.16/", "http://metadata.google.internal/", "http://instance-data.ec2.internal/"} {
			require.Error(t, Allowing(broad).Validate(context.Background(), u), u)
		}
	})

	t.Run("EVT-274 a listed name that resolves to metadata is refused", func(t *testing.T) {
		named := mustAllowlist(t, "evil.corp.example")
		setLookup(t, func(string) ([]string, error) { return []string{"169.254.169.254"}, nil })
		require.Error(t, Allowing(named).Validate(context.Background(), "http://evil.corp.example/"))
		rec := &dialRecorder{}
		dial := safeDialContext(named, rec.dial)
		_, err := dial(context.Background(), "tcp", "evil.corp.example:80")
		require.ErrorIs(t, err, errResolvedPrivate)
		assert.Empty(t, rec.addrs())
	})

	t.Run("EVT-274 odd IP notation stays refused whatever is listed", func(t *testing.T) {
		everything := mustAllowlist(t, "0.0.0.0/0")
		for _, u := range []string{"http://0177.0.0.1/", "http://2130706433/", "http://127.1/"} {
			require.Error(t, Allowing(everything).Validate(context.Background(), u), u)
		}
	})

	t.Run("EVT-274 the guard of every other caller does not see the list", func(t *testing.T) {
		_ = mustAllowlist(t, "10.0.0.0/8", "127.0.0.0/8")
		require.Error(t, Strict().Validate(context.Background(), "http://10.1.2.3/hook"))
		require.Error(t, Strict().Validate(context.Background(), "http://127.0.0.1/hook"))

		rec := &dialRecorder{}
		_, err := testSafeDial(nil)(context.Background(), "tcp", "10.1.2.3:80")
		require.Error(t, err)
		assert.Empty(t, rec.addrs())
		_, err = newExternalTransport(nil, rec.dial).DialContext(context.Background(), "tcp", "127.0.0.1:80")
		require.Error(t, err)
		assert.Empty(t, rec.addrs())
	})
}

//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestEVT279_ListNeverOpensCloudCredentialAddressesOverIPv6(t *testing.T) {
	// GCP and OCI metadata, AWS IMDS, and the EKS Pod Identity Agent.
	addresses := []string{"fd20:ce::254", "fd00:c1::a9fe:a9fe", "fd00:ec2::254", "fd00:ec2::23"}

	t.Run("EVT-279 a listed range that spans them does not open them", func(t *testing.T) {
		broad := mustAllowlist(t, "fd00::/8")
		for _, address := range addresses {
			rec := &dialRecorder{}
			_, err := safeDialContext(broad, rec.dial)(context.Background(), "tcp", net.JoinHostPort(address, "80"))
			require.Error(t, err, address)
			assert.Empty(t, rec.addrs(), address)
			require.Error(t, Allowing(broad).Validate(context.Background(), "http://["+address+"]/"), address)
		}
		require.NoError(t, Allowing(broad).Validate(context.Background(), "http://[fd20:ce::253]/"), "a neighbor is in the range")
	})

	t.Run("EVT-279 nor does a listed name that resolves to one", func(t *testing.T) {
		named := mustAllowlist(t, "collector.corp.example")
		for _, address := range addresses {
			setLookup(t, func(string) ([]string, error) { return []string{address}, nil })
			require.Error(t, Allowing(named).Validate(context.Background(), "http://collector.corp.example/"), address)
		}
	})
}

// A caller keeps its port list for public destinations by leaving it off only
// when ValidateViaList says so. The dialer takes the first answer, so one public
// answer is enough for the port list to apply.
//
//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestEVT280_PortListStaysForAPublicAnswer(t *testing.T) {
	const public, listed = "93.184.216.34", "10.20.4.5"
	allow := mustAllowlist(t, "10.20.0.0/16", "collector.localhost")

	for _, tc := range []struct {
		name, host string
		answers    []string
		viaList    bool
	}{
		{name: "a public answer before a listed one", host: "mixed.corp.example", answers: []string{public, listed}},
		{name: "a public answer after a listed one", host: "mixed.corp.example", answers: []string{listed, public}},
		{name: "a listed blocked name that answers public", host: "collector.localhost", answers: []string{public}},
		{name: "only listed answers", host: "mixed.corp.example", answers: []string{listed, "10.20.4.6"}, viaList: true},
		{name: "a listed blocked name that answers private", host: "collector.localhost", answers: []string{"10.77.0.2"}, viaList: true},
	} {
		t.Run("EVT-280 "+tc.name, func(t *testing.T) {
			setLookup(t, func(string) ([]string, error) { return tc.answers, nil })

			viaList, err := Allowing(allow).ValidateViaList(context.Background(), "http://"+tc.host+":3100/push")

			require.NoError(t, err)
			assert.Equal(t, tc.viaList, viaList)
		})
	}
}
