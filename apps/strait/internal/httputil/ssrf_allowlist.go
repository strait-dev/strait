package httputil

import (
	"fmt"
	"net"
	"strings"
)

// PrivateAllowlist is a set of private destinations an operator chose to let one
// kind of outbound call reach. It never replaces the SSRF guard: a destination
// that is not on it is judged as before, and the guard runs on every dial.
//
// A nil *PrivateAllowlist allows nothing, and every method accepts it.
type PrivateAllowlist struct {
	hosts map[string]struct{}
	nets  []*net.IPNet
	// all lets every destination through and turns the dial-time check off. It
	// is the ALLOW_PRIVATE_ENDPOINTS switch of a local or self-host deployment,
	// never the result of parsing an operator list.
	all bool
}

// allowAllPrivate is the list behind AllowPrivate(true).
var allowAllPrivate = &PrivateAllowlist{all: true}

// neverAllowedNets are ranges no list can open. They hold the cloud metadata
// and host-side services that answer any guest, so a listed range that spans
// one (a whole /16, say) still refuses it.
var neverAllowedNets = mustParseNets(
	"169.254.0.0/16",         // link-local, including the 169.254.169.254 metadata address
	"fe80::/10",              // IPv6 link-local
	"0.0.0.0/8",              // unspecified
	"::/128",                 // IPv6 unspecified: the host's own loopback answers a dial to it
	"224.0.0.0/4",            // multicast
	"ff00::/8",               // IPv6 multicast
	"168.63.129.16/32",       // Azure wire server
	"100.100.100.200/32",     // Alibaba metadata
	"fd00:ec2::254/128",      // AWS IMDS over IPv6
	"fd00:ec2::23/128",       // AWS EKS Pod Identity Agent over IPv6
	"fd20:ce::254/128",       // Google Cloud metadata over IPv6
	"fd00:c1::a9fe:a9fe/128", // Oracle Cloud IMDS over IPv6
)

// neverAllowedHosts are the metadata names no list can open.
var neverAllowedHosts = []string{
	"metadata.google.internal",
	"instance-data.ec2.internal",
}

func mustParseNets(cidrs ...string) []*net.IPNet {
	nets := make([]*net.IPNet, 0, len(cidrs))
	for _, cidr := range cidrs {
		_, network, err := net.ParseCIDR(cidr)
		if err != nil {
			panic(fmt.Sprintf("httputil: bad CIDR %q: %v", cidr, err))
		}
		nets = append(nets, network)
	}
	return nets
}

// ParsePrivateAllowlist reads the entries of an operator setting. An entry is a
// host name, an IP address, or a CIDR range; blank entries are skipped. It
// returns a nil list for no entries, and an error naming the first entry that is
// none of those, so a typo fails the start instead of silently allowing less or
// more than the operator meant.
//
// A host name entry allows that exact name (not its subdomains) and whatever
// it resolves to, except the ranges in neverAllowedNets. An IP or CIDR entry
// allows an IP literal in it, and a name whose private answers all fall in it.
func ParsePrivateAllowlist(entries []string) (*PrivateAllowlist, error) {
	var list PrivateAllowlist
	for _, raw := range entries {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			continue
		}
		switch {
		case strings.Contains(entry, "/"):
			_, network, err := net.ParseCIDR(entry)
			if err != nil {
				return nil, fmt.Errorf("private allowlist entry %q is not a valid CIDR", entry)
			}
			list.nets = append(list.nets, network)
		case net.ParseIP(entry) != nil:
			ip := net.ParseIP(entry)
			bits := 8 * net.IPv6len
			if ip.To4() != nil {
				bits = 8 * net.IPv4len
			}
			list.nets = append(list.nets, &net.IPNet{IP: ip, Mask: net.CIDRMask(bits, bits)})
		default:
			host, err := normalizeHost(entry)
			if err != nil || !isPlainHostName(host) || hostIsNonCanonicalIPv4(host) {
				return nil, fmt.Errorf("private allowlist entry %q is not a host name, IP address, or CIDR", entry)
			}
			if list.hosts == nil {
				list.hosts = map[string]struct{}{}
			}
			list.hosts[host] = struct{}{}
		}
	}
	if len(list.hosts) == 0 && len(list.nets) == 0 {
		return nil, nil
	}
	return &list, nil
}

// isPlainHostName reports whether host is made of host name labels only: no
// port, path, user, wildcard, or space.
func isPlainHostName(host string) bool {
	if host == "" || len(host) > 253 {
		return false
	}
	for i := range len(host) {
		c := host[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '-', c == '_', c == '.':
		default:
			return false
		}
	}
	return !strings.HasPrefix(host, ".") && !strings.Contains(host, "..")
}

// IsEmpty reports whether the list allows nothing.
func (a *PrivateAllowlist) IsEmpty() bool {
	return a == nil || (!a.all && len(a.hosts) == 0 && len(a.nets) == 0)
}

// allowsAll reports whether the list lets every destination through.
func (a *PrivateAllowlist) allowsAll() bool {
	return a != nil && a.all
}

// permitsName reports whether host, already normalized, is on the list by name.
func (a *PrivateAllowlist) permitsName(host string) bool {
	if a == nil {
		return false
	}
	if a.all {
		return true
	}
	if _, listed := a.hosts[host]; !listed {
		return false
	}
	for _, never := range neverAllowedHosts {
		if host == never || strings.HasSuffix(host, "."+never) {
			return false
		}
	}
	return true
}

// permitsIP reports whether the private address ip may be reached. named says
// the host that resolved to it is on the list by name. An address in
// neverAllowedNets is refused whatever the list holds, in its IPv4-mapped and
// translated forms too. A listed name reaches any private answer except
// loopback, in any spelling: the Strait host's own services (Postgres, Redis,
// the ops port) are reached only when the operator lists a loopback address or
// range itself, so a drain URL a project user chose cannot be pointed at them
// through a name. The unspecified address is in neverAllowedNets because a dial
// to it reaches the local host.
func (a *PrivateAllowlist) permitsIP(ip net.IP, named bool) bool {
	if a == nil {
		return false
	}
	if a.all {
		return true
	}
	if neverAllowed(ip) {
		return false
	}
	if named && !reachesLoopback(ip) {
		return true
	}
	for _, network := range a.nets {
		if network.Contains(ip) {
			return true
		}
	}
	return false
}

func neverAllowed(ip net.IP) bool {
	for _, network := range neverAllowedNets {
		if network.Contains(ip) {
			return true
		}
	}
	if len(ip) == net.IPv6len {
		if v4 := embeddedIPv4(ip); v4 != nil {
			return neverAllowed(v4)
		}
	}
	return false
}

// reachesLoopback reports whether a dial to ip lands on the local host: a
// loopback address, or an IPv4-compatible, NAT64, or 6to4 form that carries one.
func reachesLoopback(ip net.IP) bool {
	if ip.IsLoopback() {
		return true
	}
	if len(ip) == net.IPv6len {
		if v4 := embeddedIPv4(ip); v4 != nil {
			return reachesLoopback(v4)
		}
	}
	return false
}
