package httputil

import (
	"context"
	"net"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// SEC-110: an IPv6 range that the IANA special-purpose registry marks as not globally reachable is refused like the
// others, when a customer address is saved and when it is called.
//
//nolint:paralleltest // changes the package variable lookupHost
func TestSEC110_TheRestOfTheIPv6SpecialRangesAreRefused(t *testing.T) {
	withSweepDNS(t, nil)
	for _, tc := range []struct{ name, host string }{
		{"control: documentation", "[2001:db8::1]"},
		{"Teredo", "[2001::1]"},
		{"documentation, RFC 9637", "[3fff::1]"},
		{"segment routing identifiers", "[5f00::1]"},
		{"discard only", "[100::1]"},
	} {
		t.Run("SEC-110 "+tc.name, func(t *testing.T) {
			assert.True(t, isPrivateIP(net.ParseIP(strings.Trim(tc.host, "[]"))), "called")
			require.Error(t, Strict().Validate(context.Background(), "https://"+tc.host+"/hook"), "saved")
		})
	}
	require.NoError(t, Strict().Validate(context.Background(), "https://[2606:4700::1111]/hook"), "a public address")
}
