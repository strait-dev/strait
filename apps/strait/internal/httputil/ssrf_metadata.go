package httputil

import (
	"errors"
	"net"
	"strings"
)

// metadataNets are the cloud instance metadata and credential addresses, and all
// of link-local, where most of them live. What answers there hands out the
// credentials of the machine Strait runs on, so no Guard opens them: not
// ALLOW_PRIVATE_ENDPOINTS and not an operator list. Every entry must also be a
// private address to isPrivateIP, which is what Strict refuses. Adding to the
// list is safe; removing from it is an auth boundary change.
var metadataNets = mustParseNets(
	// Instance metadata of AWS, Azure, Google Cloud, Oracle, OpenStack and
	// others (169.254.169.254), AWS ECS task credentials (169.254.170.2), the EKS
	// Pod Identity Agent (169.254.170.23), and Scaleway (169.254.42.42).
	"169.254.0.0/16",
	// IPv6 link-local; OpenStack and Akamai serve metadata at fe80::a9fe:a9fe.
	"fe80::/10",
	"168.63.129.16/32",       // Azure wire server
	"100.100.100.200/32",     // Alibaba Cloud metadata
	"192.0.0.192/32",         // Oracle Cloud Classic metadata
	"fd00:ec2::254/128",      // AWS IMDS over IPv6
	"fd00:ec2::23/128",       // AWS EKS Pod Identity Agent over IPv6
	"fd20:ce::254/128",       // Google Cloud metadata over IPv6
	"fd00:c1::a9fe:a9fe/128", // Oracle Cloud metadata over IPv6
	"fd00:a9fe:a9fe::1/128",  // Akamai (Linode) metadata over IPv6
	"fd00:42::42/128",        // Scaleway metadata over IPv6
)

// metadataHosts are the names of metadata services. Like metadataNets, no Guard
// opens them, whatever they resolve to.
var metadataHosts = []string{
	"metadata.google.internal",
	"instance-data.ec2.internal",
}

// errBlockedMetadata is the refusal of a Guard that allows private
// destinations, which can only be refusing a metadata or link-local one.
var errBlockedMetadata = errors.New("ssrf: blocked metadata or link-local address")

var nat64LocalUseNet = mustParseNets("64:ff9b:1::/48")[0]

// nat64LocalUseOffsets are where RFC 6052 puts the four IPv4 bytes for each
// prefix length that fits inside 64:ff9b:1::/48 (/48, /56, /64 and /96). The
// network picks the length, so each reading is checked.
var nat64LocalUseOffsets = [...][net.IPv4len]int{
	{6, 7, 9, 10},
	{7, 9, 10, 11},
	{9, 10, 11, 12},
	{12, 13, 14, 15},
}

// nat64LocalUseIPv4s returns every IPv4 address ip can carry under an RFC 6052
// embedding in the local-use NAT64 block 64:ff9b:1::/48. The network fixes the
// prefix length, so every offset is a possible reading of the same address.
func nat64LocalUseIPv4s(ip net.IP) []net.IP {
	if len(ip) != net.IPv6len || !nat64LocalUseNet.Contains(ip) {
		return nil
	}
	v4s := make([]net.IP, 0, len(nat64LocalUseOffsets))
	for _, at := range nat64LocalUseOffsets {
		v4s = append(v4s, net.IPv4(ip[at[0]], ip[at[1]], ip[at[2]], ip[at[3]]))
	}
	return v4s
}

// isMetadataIP reports whether ip is a metadata or link-local address, written
// plainly or inside an IPv6 form that carries an IPv4 address.
func isMetadataIP(ip net.IP) bool {
	if inNets(metadataNets, ip) {
		return true
	}
	if len(ip) != net.IPv6len {
		return false
	}
	if v4 := embeddedIPv4(ip); v4 != nil && isMetadataIP(v4) {
		return true
	}
	for _, v4 := range nat64LocalUseIPv4s(ip) {
		if inNets(metadataNets, v4) {
			return true
		}
	}
	return false
}

// isMetadataHost reports whether host, already normalized, is a metadata name or
// a subdomain of one.
func isMetadataHost(host string) bool {
	for _, name := range metadataHosts {
		if host == name || strings.HasSuffix(host, "."+name) {
			return true
		}
	}
	return false
}

func inNets(nets []*net.IPNet, ip net.IP) bool {
	for _, network := range nets {
		if network.Contains(ip) {
			return true
		}
	}
	return false
}
