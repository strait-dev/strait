package httputil

import (
	"context"
	"net"
	"net/netip"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FuzzTOOL111StrictRefusesPrivateAnswers gives the strict guard any address,
// written in the URL or answered by DNS, as itself and in the IPv6 forms that
// carry an IPv4 address. What the standard library calls loopback, private,
// link-local, multicast or unspecified is never accepted.
func FuzzTOOL111StrictRefusesPrivateAnswers(f *testing.F) {
	for _, seed := range []string{
		"127.0.0.1", "10.0.0.1", "172.31.255.255", "192.168.0.1", "169.254.169.254", "0.0.0.0", "224.0.0.1",
		"93.184.216.34", "::1", "::", "fe80::1", "fc00::1", "ff02::1", "2606:2800:220:1::1", "64:ff9b::a9fe:a9fe",
	} {
		addr := netip.MustParseAddr(seed)
		f.Add(addr.AsSlice())
	}
	internal := func(a netip.Addr) bool {
		a = a.Unmap()
		return a.IsLoopback() || a.IsPrivate() || a.IsLinkLocalUnicast() || a.IsMulticast() || a.IsUnspecified()
	}

	f.Fuzz(func(t *testing.T, raw []byte) {
		addr, ok := netip.AddrFromSlice(raw)
		if !ok || !internal(addr) {
			return
		}
		forms := []netip.Addr{addr}
		if addr.Is4() {
			v4 := addr.As4()
			mapped := netip.AddrFrom16(addr.As16())
			nat64 := netip.AddrFrom16([16]byte{0, 0x64, 0xff, 0x9b, 0, 0, 0, 0, 0, 0, 0, 0, v4[0], v4[1], v4[2], v4[3]})
			sixToFour := netip.AddrFrom16([16]byte{0x20, 0x02, v4[0], v4[1], v4[2], v4[3]})
			forms = append(forms, mapped, nat64, sixToFour)
		}
		for _, form := range forms {
			restore := SetLookupHostForTest(func(string) ([]string, error) { return []string{form.String()}, nil })
			err := Strict().Validate(context.Background(), "https://answers.example.test/hook")
			restore()
			require.Error(t, err, "a name answering %s was accepted", form)

			literal := "https://" + net.JoinHostPort(form.String(), "443") + "/hook"
			assert.Error(t, Strict().Validate(context.Background(), literal), "%s was accepted", literal)
		}
	})
}
