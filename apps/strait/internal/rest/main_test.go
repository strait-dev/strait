package rest

import (
	"net"
	"os"
	"testing"

	"go.uber.org/goleak"

	"strait/internal/httputil"
	"strait/internal/testutil/leakcheck"
)

// unresolvedTestHost is the one name the suite's resolver does not know.
const unresolvedTestHost = "not-yet.example.com"

// TestMain installs a mock DNS resolver for the entire API test suite so that
// ValidateExternalURL (which rejects DNS lookup failures to prevent SSRF) does
// not fail on synthetic hostnames used in tests.
func TestMain(m *testing.M) {
	installHumaErrorOverride()

	restore := httputil.SetLookupHostForTest(func(host string) ([]string, error) {
		switch host {
		case unresolvedTestHost:
			return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
		case "internal.example.com":
			return []string{"10.0.0.5"}, nil
		case "sneaky.example.com":
			return []string{"93.184.216.34", "192.168.1.1"}, nil
		case "imds.example.com":
			return []string{"169.254.169.254"}, nil
		case "loopback.example.com":
			return []string{"127.0.0.1"}, nil
		case "ipv6private.example.com":
			return []string{"::1"}, nil
		default:
			// Resolve all other hostnames as public for test convenience.
			return []string{"93.184.216.34"}, nil
		}
	})

	code := m.Run()
	restore()
	os.Exit(leakcheck.Verify(code,
		// The statsviz debug server is process-wide and has no stop; the tests of
		// the debug routes build one.
		goleak.IgnoreAnyFunction("github.com/arl/statsviz.(*Server).init.func1"),
		// Tests of one cache build it without Stop; Server.Close stops every cache
		// a Server owns, and the Server tests below it close their Servers.
		goleak.IgnoreAnyFunction("github.com/maypok86/otter/v2.periodicCleanUp[...]"),
	))
}
