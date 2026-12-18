package httputil

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/net/idna"
)

// privateRanges contains CIDR blocks that must be blocked to prevent SSRF.
var privateRanges = mustParsePrivateRanges()

func mustParsePrivateRanges() []*net.IPNet {
	cidrs := []string{
		"127.0.0.0/8",        // loopback
		"10.0.0.0/8",         // RFC 1918
		"172.16.0.0/12",      // RFC 1918
		"192.168.0.0/16",     // RFC 1918
		"169.254.0.0/16",     // link-local
		"100.64.0.0/10",      // CGNAT (RFC 6598)
		"0.0.0.0/8",          // unspecified
		"192.0.0.0/24",       // IETF protocol assignments
		"192.0.2.0/24",       // documentation
		"192.88.99.0/24",     // deprecated 6to4 relay anycast
		"198.18.0.0/15",      // benchmarking
		"198.51.100.0/24",    // documentation
		"203.0.113.0/24",     // documentation
		"224.0.0.0/4",        // multicast
		"240.0.0.0/4",        // reserved
		"255.255.255.255/32", // limited broadcast
		"::1/128",            // IPv6 loopback
		"::ffff:0:0:0/96",    // IPv4-translated, SIIT (RFC 7915)
		"fc00::/7",           // IPv6 unique local
		"fe80::/10",          // IPv6 link-local
		"fec0::/10",          // deprecated IPv6 site-local
		"ff00::/8",           // IPv6 multicast
		"2001:db8::/32",      // documentation
		"2001:2::/48",        // benchmarking
		"2001:10::/28",       // deprecated ORCHID
		"2001::/32",          // Teredo tunnels (RFC 4380)
		"3fff::/20",          // documentation (RFC 9637)
		"5f00::/16",          // segment routing (RFC 9602)
		"100::/64",           // discard-only (RFC 6666)
		"64:ff9b::/96",       // NAT64 well-known prefix (RFC 6052)
		"64:ff9b:1::/48",     // NAT64 local-use block (RFC 8215)
		"2002::/16",          // 6to4 (RFC 3056)
		// Cloud-internal addresses that sit in public space. Fixed NAT egress does
		// not make them safe: the Azure wire server answers any guest on the
		// network (DISP-Q6).
		"168.63.129.16/32", // Azure wire server and host-side metadata
	}
	ranges := make([]*net.IPNet, 0, len(cidrs))
	for _, cidr := range cidrs {
		_, network, err := net.ParseCIDR(cidr)
		if err != nil {
			// This is static package data. A parse failure means the binary was
			// built with an invalid SSRF guardrail and must not start.
			panic(fmt.Sprintf("httputil: bad CIDR %q: %v", cidr, err))
		}
		ranges = append(ranges, network)
	}
	return ranges
}

// blockedHosts are hostnames (case-insensitive) that must never be targeted.
//
// A name is blocked when it equals an entry or is a subdomain of one, so
// "localhost.", "a.localhost", and "instance-data.ec2.internal" all match.
var blockedHosts = append([]string{"localhost"}, metadataHosts...)

// lookupHost answers lookups in place of DNS in tests. It is nil in the server.
var lookupHost func(host string) ([]string, error)

// dnsLookupTimeout is the longest the guard waits for one answer from DNS, however long the
// request that needs it is willing to wait.
var dnsLookupTimeout = 10 * time.Second

// lookupHostContext resolves host and returns when ctx ends or dnsLookupTimeout passes, whichever
// is first, so a name server that never answers does not hold the caller after its request was
// canceled.
//
// It calls LookupIPAddr and not LookupHost: both give the same addresses, but Go's own resolver
// reads a canceled context only between queries, and only LookupIPAddr returns while a query is
// still waiting. Callers that look up one name at the same moment may share an answer. Each of
// them judges every address of it, and dials only an address it judged.
func lookupHostContext(ctx context.Context, host string) ([]string, error) {
	if lookupHost != nil {
		return lookupHost(host)
	}
	ctx, cancel := context.WithTimeout(ctx, dnsLookupTimeout)
	defer cancel()
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	addrs := make([]string, 0, len(ips))
	for _, ip := range ips {
		addrs = append(addrs, ip.String())
	}
	return addrs, nil
}

// SetLookupHostForTest answers the lookups of every Guard with fn instead of DNS.
// It returns a restore function that must be called to reset the original resolver.
// This is intended for use in tests outside the httputil package.
func SetLookupHostForTest(fn func(string) ([]string, error)) func() {
	orig := lookupHost
	lookupHost = fn
	return func() { lookupHost = orig }
}

// Guard is the outbound-destination policy of one kind of sender: which private
// destinations it may reach. The zero Guard, and Strict, refuse every private,
// loopback, link-local, and metadata address, which is what every sender facing
// a customer-chosen URL gets. No Guard reaches a metadata or link-local address
// (metadataNets) or a metadata name. A Guard is a small value; copy it freely.
type Guard struct {
	allow      *PrivateAllowlist
	requireTLS bool
}

// WithRequireTLS makes the guard refuse plaintext http URLs as well as its
// private-destination rules. It applies wherever Validate or ValidateWritten
// is called, including send-time checks on stored destinations.
func (g Guard) WithRequireTLS(require bool) Guard {
	g.requireTLS = require
	return g
}

// URLIsHTTPS reports whether rawURL is a syntactically valid https URL with a
// host. It performs no DNS lookup or destination policy check.
func URLIsHTTPS(rawURL string) bool {
	u, err := url.Parse(rawURL)
	if err != nil || u == nil {
		return false
	}
	return u.Scheme == schemeHTTPS && u.Host != ""
}

const schemeHTTPS = "https"

// Strict is the Guard that reaches no private destination.
func Strict() Guard { return Guard{} }

// AllowPrivate is the Guard of a deployment that sets ALLOW_PRIVATE_ENDPOINTS:
// with on true it lets every destination through but the metadata and link-local
// ones, as local and self-host work needs; with on false it is Strict.
func AllowPrivate(on bool) Guard {
	if on {
		return Guard{allow: allowAllPrivate}
	}
	return Guard{}
}

// Allowing is the Guard that also lets the private destinations on list
// through. It never replaces the SSRF checks: a destination that is not on the
// list is judged as before. A nil list is Strict.
func Allowing(list *PrivateAllowlist) Guard {
	return Guard{allow: list}
}

// safeDialContext returns a DialContext that prevents DNS rebinding SSRF by
// resolving the target host itself, refusing every private or internal answer
// that allow does not permit, and dialing the vetted IP literal. The check runs
// on each dial, so a name that later resolves outside the list is still
// refused.
//
// With a list, a public address must also use a port of CheckPublicPort: a
// listed destination may be registered on any port, and its name can answer a
// public address by the time of the dial.
//
// A guard that allows private destinations tries each vetted answer until one
// connects, as a plain dialer would: on a self-host machine a name such as
// localhost often has an answer nothing listens on.
//
// dial is the final dial, injected so tests can observe which address the guard
// hands to the network without opening sockets.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // address guard: every refusal stays on one ordered path, restructuring it is a security review
func safeDialContext(
	allow *PrivateAllowlist,
	dial func(context.Context, string, string) (net.Conn, error),
) func(context.Context, string, string) (net.Conn, error) {
	dialChecked := func(ctx context.Context, network string, ip net.IP, port string) (net.Conn, error) {
		if !allow.allowsAll() && !isPrivateIP(ip) && CheckPublicPort(port) != nil {
			return nil, errors.New("ssrf: blocked port for a public destination")
		}
		return dial(ctx, network, net.JoinHostPort(ip.String(), port))
	}
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, errors.New("ssrf: invalid dial address")
		}
		if host == "" || port == "" {
			return nil, errors.New("ssrf: invalid dial address")
		}
		host, err = normalizeHost(host)
		if err != nil {
			return nil, errors.New("ssrf: invalid dial address")
		}
		named := allow.permitsName(host)
		if isBlockedHostName(host) && !named {
			return nil, errors.New("ssrf: blocked internal host")
		}
		if hostIsNonCanonicalIPv4(host) {
			return nil, errors.New("ssrf: host uses non-standard IP notation")
		}
		if ip := net.ParseIP(host); ip != nil {
			if isPrivateIP(ip) && !allow.permitsIP(ip, false) {
				return nil, allow.refusal(errors.New("ssrf: blocked private dial address"))
			}
			return dialChecked(ctx, network, ip, port)
		}
		addrs, lookupErr := lookupHostContext(ctx, host)
		if lookupErr != nil {
			return nil, errors.New("ssrf: DNS lookup failed")
		}
		ips, _, err := permittedResolvedIPs(addrs, allow, named)
		if err != nil {
			return nil, err
		}
		if allow.allowsAll() {
			return dialFirstAnswering(ctx, ips, func(ctx context.Context, ip net.IP) (net.Conn, error) {
				return dialChecked(ctx, network, ip, port)
			})
		}
		return dialChecked(ctx, network, ips[0], port)
	}
}

const (
	dialTimeout = 30 * time.Second
	// minDialAttempt is the least time one address of several is given, as in
	// net.Dialer.
	minDialAttempt = 2 * time.Second
)

// dialFirstAnswering dials ips in order until one connects, and returns the first
// error when none does. Each attempt gets an equal share of the time left, so an
// address that never answers does not use all of it.
func dialFirstAnswering(
	ctx context.Context,
	ips []net.IP,
	dial func(context.Context, net.IP) (net.Conn, error),
) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	deadline, _ := ctx.Deadline()

	attempt := func(ip net.IP, left int) (net.Conn, error) {
		share := max(time.Until(deadline)/time.Duration(left), minDialAttempt)
		attemptCtx, done := context.WithTimeout(ctx, share)
		defer done()
		return dial(attemptCtx, ip)
	}

	var firstErr error
	for i, ip := range ips {
		conn, err := attempt(ip, len(ips)-i)
		if err == nil {
			return conn, nil
		}
		if firstErr == nil {
			firstErr = err
		}
		if ctx.Err() != nil {
			break
		}
	}
	return nil, firstErr
}

// normalizeHost returns the form of host the HTTP transport dials: ASCII
// (internationalized names and full-width dots become their punycode or ASCII
// form, as net/http does), lower case, and without a trailing dot. A zone id is
// rejected: it names an interface, never a public host.
func normalizeHost(host string) (string, error) {
	if strings.ContainsRune(host, '%') {
		return "", errors.New("host has a zone id")
	}
	for i := range len(host) {
		if host[i] >= utf8.RuneSelf {
			ascii, err := idna.Lookup.ToASCII(host)
			if err != nil {
				return "", fmt.Errorf("host is not a valid name: %w", err)
			}
			host = ascii
			break
		}
	}
	host = strings.ToLower(host)
	return strings.TrimRight(host, "."), nil
}

// isBlockedHostName reports whether host is a blocked internal name or a
// subdomain of one. host must already be normalized.
func isBlockedHostName(host string) bool {
	for _, blocked := range blockedHosts {
		if host == blocked || strings.HasSuffix(host, "."+blocked) {
			return true
		}
	}
	return false
}

// hostIsNonCanonicalIPv4 reports whether host is written as an IPv4 address in
// any notation other than the canonical dotted decimal quad. Resolvers that
// follow inet_aton read "127.1", "2130706433", "0x7f.1", and "0177.0.0.1" as
// loopback, while net.ParseIP rejects them, so the guard refuses them by shape.
func hostIsNonCanonicalIPv4(host string) bool {
	if looksLikeNonStandardIP(host) {
		return true
	}
	if host == "" || net.ParseIP(host) != nil {
		return false
	}
	parts := strings.Split(host, ".")
	if len(parts) > net.IPv4len {
		return false
	}
	for _, part := range parts {
		if !isInetAtonNumber(part) {
			return false
		}
	}
	return true
}

// isInetAtonNumber reports whether part is a decimal, octal, or 0x-prefixed hex
// number as inet_aton reads one.
//
//nolint:cyclop,gocognit,gocyclo // address guard: every refusal stays on one ordered path, restructuring it is a security review
func isInetAtonNumber(part string) bool {
	if part == "" {
		return false
	}
	if len(part) >= 2 && part[0] == '0' && (part[1] == 'x' || part[1] == 'X') {
		for _, c := range part[2:] {
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
				return false
			}
		}
		return true
	}
	for _, c := range part {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

var (
	errResolvedPrivate = errors.New("ssrf: host resolves to private address")
	errNoUsableAddress = errors.New("ssrf: DNS lookup returned no usable IP addresses")
)

// permittedResolvedIPs returns the answers that may be dialed, in order. Every
// answer must be public or permitted by allow: one private answer outside the
// list refuses the host, so a name cannot mix a listed address with an unlisted
// one, or any address with a metadata one. named is true when the host itself is
// on the list. allPrivate reports that no answer is public, so the host is
// admitted only because of the list. An answer with a zone id is judged by its
// address.
func permittedResolvedIPs(addrs []string, allow *PrivateAllowlist, named bool) (ips []net.IP, allPrivate bool, err error) {
	public := false
	for _, addr := range addrs {
		literal, _, _ := strings.Cut(addr, "%")
		ip := net.ParseIP(literal)
		if ip == nil {
			continue
		}
		if isPrivateIP(ip) {
			if !allow.permitsIP(ip, named) {
				return nil, false, allow.refusal(errResolvedPrivate)
			}
		} else {
			public = true
		}
		ips = append(ips, ip)
	}
	if len(ips) == 0 {
		return nil, false, errNoUsableAddress
	}
	return ips, !public, nil
}

// NewExternalTransport returns an HTTP transport for untrusted, user-supplied
// URLs. It validates resolved addresses at dial time, which closes the gap
// between registration-time URL validation and delivery-time DNS answers.
//
// The transport sets no Proxy, so HTTP_PROXY and HTTPS_PROXY never reroute a
// call around the guarded dialer.
func NewExternalTransport(g Guard) *http.Transport {
	dialer := &net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: 30 * time.Second,
	}
	return newExternalTransport(g.allow, dialer.DialContext)
}

func newExternalTransport(
	allow *PrivateAllowlist,
	dial func(context.Context, string, string) (net.Conn, error),
) *http.Transport {
	return &http.Transport{
		DialContext:         safeDialContext(allow, dial),
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout: 10 * time.Second,
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 10,
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   true,
	}
}

// isPrivateIP reports whether ip belongs to a private, loopback, link-local,
// CGNAT, or otherwise internal network range.
func isPrivateIP(ip net.IP) bool {
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsMulticast() ||
		ip.IsLinkLocalMulticast() || ip.IsUnspecified() {
		return true
	}
	for _, network := range privateRanges {
		if network.Contains(ip) {
			return true
		}
	}
	if len(ip) == net.IPv6len {
		if v4 := embeddedIPv4(ip); v4 != nil {
			return isPrivateIP(v4)
		}
	}
	return false
}

var siitNet = mustParseNets("::ffff:0:0:0/96")[0]

// embeddedIPv4 returns the IPv4 address embedded inside an IPv6 transition or
// translation form, or nil if ip does not carry one. Callers re-run the
// private-IP check against the returned address so that IMDS, loopback, and
// other IPv4-side ranges still fire when the attacker hands us the IPv6 shape.
//
// Forms handled:
//   - ::ffff:x.x.x.x    IPv4-mapped, caught by net.IP.To4
//   - ::x.x.x.x         IPv4-compatible (deprecated, RFC 4291)
//   - ::ffff:0:x.x.x.x  IPv4-translated, SIIT (RFC 7915)
//   - 64:ff9b::/96      NAT64 well-known prefix (RFC 6052)
//   - 2002::/16         6to4 (RFC 3056); embedded IPv4 lives in bytes 2..6
//
// In NAT64/DNS64 deployments (AWS IPv6-only subnets, IPv6-mostly Kubernetes)
// an attacker-controlled hostname can resolve to 64:ff9b::a9fe:a9fe, the
// NAT64 form of 169.254.169.254, and slip past a guard that only decoded the
// IPv4-mapped and IPv4-compatible shapes.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // address guard: one branch per IPv6 form that carries an IPv4 address
func embeddedIPv4(ip net.IP) net.IP {
	// IPv4-mapped: To4() returns non-nil for ::ffff:x.x.x.x.
	if v4 := ip.To4(); v4 != nil && !ip.Equal(v4) {
		return v4
	}
	// IPv4-compatible: first 96 bits are zero, last 32 bits are the IPv4
	// address. To4() returns nil for these. ::1 has that shape but is the IPv6
	// loopback address (RFC 4291), not a spelling of 0.0.0.1.
	if ip.Equal(net.IPv6loopback) {
		return nil
	}
	allZero := true
	for i := range 12 {
		if ip[i] != 0 {
			allZero = false
			break
		}
	}
	if allZero && (ip[12] != 0 || ip[13] != 0 || ip[14] != 0 || ip[15] != 0) {
		return net.IPv4(ip[12], ip[13], ip[14], ip[15])
	}
	// IPv4-translated ::ffff:0:x.x.x.x, one group to the left of IPv4-mapped.
	if siitNet.Contains(ip) {
		return net.IPv4(ip[12], ip[13], ip[14], ip[15])
	}
	// NAT64 well-known prefix 64:ff9b::, embedded IPv4 in the low 32 bits.
	if ip[0] == 0x00 && ip[1] == 0x64 && ip[2] == 0xff && ip[3] == 0x9b &&
		ip[4] == 0x00 && ip[5] == 0x00 && ip[6] == 0x00 && ip[7] == 0x00 &&
		ip[8] == 0x00 && ip[9] == 0x00 && ip[10] == 0x00 && ip[11] == 0x00 {
		return net.IPv4(ip[12], ip[13], ip[14], ip[15])
	}
	// NAT64 local-use prefix 64:ff9b:1::/96 (RFC 8215), embedded IPv4 in the low
	// 32 bits. The whole 64:ff9b:1::/48 block is also blocked by privateRanges;
	// decoding here lets the embedded IPv4 itself be range-checked.
	if ip[0] == 0x00 && ip[1] == 0x64 && ip[2] == 0xff && ip[3] == 0x9b &&
		ip[4] == 0x00 && ip[5] == 0x01 && ip[6] == 0x00 && ip[7] == 0x00 &&
		ip[8] == 0x00 && ip[9] == 0x00 && ip[10] == 0x00 && ip[11] == 0x00 {
		return net.IPv4(ip[12], ip[13], ip[14], ip[15])
	}
	// 6to4: 2002:WWXX:YYZZ::/48, embedded IPv4 in bytes 2..6.
	// 2002:7f00:0001:: is 6to4 of 127.0.0.1.
	if ip[0] == 0x20 && ip[1] == 0x02 {
		return net.IPv4(ip[2], ip[3], ip[4], ip[5])
	}
	return nil
}

// looksLikeNonStandardIP detects IP-like hostnames that use non-standard
// notation (octal, hex-per-octet, or decimal-encoded) which Go's net.ParseIP
// rejects but OS DNS resolvers may interpret as loopback/private addresses.
// Examples: "0177.0.0.1" (octal for 127.0.0.1), "0x7f.0.0.1".
//
//nolint:cyclop,gocognit,gocyclo // address guard: every refusal stays on one ordered path, restructuring it is a security review
func looksLikeNonStandardIP(host string) bool {
	// Must look like a dotted-quad (4 parts separated by dots).
	parts := strings.Split(host, ".")
	if len(parts) != net.IPv4len {
		return false
	}
	allNumeric := true
	hasLeadingZero := false
	for _, part := range parts {
		if part == "" {
			return false
		}
		// Check if this part is numeric (decimal, octal, or hex).
		isNumeric := true
		for _, c := range part {
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') && c != 'x' && c != 'X' {
				isNumeric = false
				break
			}
		}
		if !isNumeric {
			allNumeric = false
		}
		// Leading zero in a numeric part signals octal notation.
		if len(part) > 1 && part[0] == '0' && isNumeric {
			hasLeadingZero = true
		}
	}
	// If all parts are numeric and any has a leading zero (octal) or hex prefix,
	// this is a non-standard IP representation.
	if allNumeric && hasLeadingZero {
		return true
	}
	// Hex-per-octet: 0x7f.0.0.1
	for _, part := range parts {
		if len(part) > 2 && (part[:2] == "0x" || part[:2] == "0X") {
			return true
		}
	}
	return false
}

// Validate checks that rawURL is a safe, externally-routable HTTP(S) URL. It
// rejects:
//   - non-HTTP(S) schemes
//   - empty or missing host
//   - localhost and cloud metadata hostnames
//   - IP literals in private/loopback/link-local/CGNAT ranges
//   - hostnames that resolve to private IPs
//
// except the private destinations the Guard lets through: a host on its list,
// an IP literal in it, or a name whose every private answer is in it. The host
// is resolved with a deadline (dnsLookupTimeout) that also ends with ctx, so a
// name server that never answers does not hold the caller. The check is for
// registration; the transport runs it again on every dial.
//
// AllowPrivate(true) still refuses a URL that is not HTTP(S), that writes an
// IPv4 address in a non-standard notation, or that names or resolves to a
// metadata or link-local address. It accepts a name that does not resolve yet:
// self-host and local setups register a service before its name exists.
func (g Guard) Validate(ctx context.Context, rawURL string) error {
	_, err := g.ValidateViaList(ctx, rawURL)
	return err
}

// ValidateViaList is Validate that also reports whether every address the URL
// can reach was admitted only because of the list: a private literal the list
// covers, or a name whose answers are all private. A caller that keeps extra
// rules for public destinations, such as a port list, can leave them off for
// these. One public answer is enough for the rules to apply, since it may be the
// one dialed.
func (g Guard) ValidateViaList(ctx context.Context, rawURL string) (viaList bool, err error) {
	return validateExternalURL(ctx, rawURL, g.allow, g.requireTLS)
}

// ValidateWritten is Validate for a caller that dials through
// NewExternalTransport of the same Guard: it judges rawURL as written, the
// scheme, the host name, and an IP literal, and resolves nothing. The dial judges
// the addresses a name answers with, so a name server that fails or is slow does
// not change what the caller decides.
func (g Guard) ValidateWritten(rawURL string) error {
	_, _, err := judgeWritten(rawURL, g.allow, g.requireTLS)
	return err
}

// ValidateWrittenWithPortList is ValidateWritten for a caller whose URL is held
// to the public webhook and endpoint port list, like the API write path. A
// deployment that allows private destinations keeps any port, matching
// validateWithPortList.
func (g Guard) ValidateWrittenWithPortList(rawURL string) error {
	_, literal, err := judgeWritten(rawURL, g.allow, g.requireTLS)
	if err != nil {
		return err
	}
	if g.allow.allowsAll() || (literal != nil && isPrivateIP(literal)) {
		return nil
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("invalid URL: %w", err)
	}
	return CheckPublicPort(u.Port())
}

// judgeWritten applies the checks that need no lookup. It returns the normalized
// host, and the address when the host is an IP literal.
//
//nolint:cyclop,gocyclo // address guard: every refusal stays on one ordered path, restructuring it is a security review
func judgeWritten(rawURL string, allow *PrivateAllowlist, requireTLS bool) (host string, literal net.IP, err error) {
	if rawURL == "" {
		return "", nil, errors.New("URL must not be empty")
	}

	u, err := url.Parse(rawURL)
	if err != nil {
		return "", nil, fmt.Errorf("invalid URL: %w", err)
	}

	if u.Scheme != "http" && u.Scheme != schemeHTTPS {
		return "", nil, fmt.Errorf("URL scheme must be http or https, got %q", u.Scheme)
	}
	if requireTLS && u.Scheme != schemeHTTPS {
		return "", nil, errors.New("URL must use https")
	}

	if u.Host == "" {
		return "", nil, errors.New("URL must have a host")
	}

	host, err = normalizeHost(u.Hostname())
	if err != nil {
		return "", nil, errors.New("URL host is not valid")
	}

	// Block well-known internal hostnames and their subdomains.
	if isBlockedHostName(host) && !allow.permitsName(host) {
		return "", nil, errors.New("URL must not point to internal host")
	}

	// Reject ambiguous IP representations that Go's net.ParseIP does not
	// handle but OS-level DNS resolvers may interpret: octal-encoded octets
	// (e.g. 0177.0.0.1 = 127.0.0.1), the short and decimal-integer forms, and
	// other non-standard notations.
	if hostIsNonCanonicalIPv4(host) {
		return "", nil, errors.New("ssrf: URL host uses non-standard IP notation")
	}

	// If the host is an IP literal, validate it directly.
	literal = net.ParseIP(host)
	if literal != nil && isPrivateIP(literal) && !allow.permitsIP(literal, false) {
		if allow.allowsAll() {
			return "", nil, errors.New("URL must not point to a metadata or link-local address")
		}
		return "", nil, errors.New("URL must not point to private or internal address")
	}
	return host, literal, nil
}

func validateExternalURL(ctx context.Context, rawURL string, allow *PrivateAllowlist, requireTLS bool) (viaList bool, err error) {
	host, literal, err := judgeWritten(rawURL, allow, requireTLS)
	if err != nil {
		return false, err
	}

	// A guard that allows private destinations keeps no port list, whatever the
	// answers are.
	anyPort := allow.allowsAll()
	if literal != nil {
		return isPrivateIP(literal) || anyPort, nil
	}
	named := allow.permitsName(host)

	// Resolve hostname and check all returned IPs. DNS resolution failure
	// is treated as a rejection to prevent DNS rebinding attacks where an
	// attacker controls a DNS server that intermittently fails. AllowPrivate
	// accepts it; the dial runs the same check on the answer it then gets.
	addrs, lookupErr := lookupHostContext(ctx, host)
	if lookupErr != nil {
		if anyPort {
			return true, nil
		}
		return false, errors.New("ssrf: DNS lookup failed")
	}
	_, allPrivate, err := permittedResolvedIPs(addrs, allow, named)
	switch {
	case errors.Is(err, errResolvedPrivate):
		return false, errors.New("URL host resolves to private address")
	case errors.Is(err, errBlockedMetadata):
		return false, errors.New("URL host resolves to a metadata or link-local address")
	case errors.Is(err, errNoUsableAddress) && anyPort:
		return true, nil
	case err != nil:
		return false, err
	}
	return allPrivate || anyPort, nil
}

// ValidateHTTPS is Validate with the https scheme required and the public
// webhook port list applied, for a URL that carries a secret, such as the
// rotation webhook of an API key. A destination admitted only through the
// operator allowlist keeps its own port.
func (g Guard) ValidateHTTPS(ctx context.Context, rawURL string) error {
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("invalid URL: %w", err)
	}
	if u.Scheme != schemeHTTPS {
		return errors.New("URL must use https")
	}
	viaList, err := g.ValidateViaList(ctx, rawURL)
	if err != nil || viaList {
		return err
	}
	return CheckPublicPort(u.Port())
}

// CheckPublicPort refuses a port that a URL a project chose may not name on a
// public destination. An empty port is the scheme's default. A destination an
// operator listed is theirs to size, so callers skip this for one that
// ValidateViaList admits only because of the list.
func CheckPublicPort(port string) error {
	if port == "" {
		return nil
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return errors.New("invalid port number")
	}
	//nolint:mnd // this case list is the table of allowed ports
	switch n {
	case 80, 443, 3000, 4000, 5000, 8080, 8443, 9000:
		return nil
	}
	return fmt.Errorf("port %d is not allowed for webhooks", n)
}

// RedactURLForLog returns a URL shape that is useful for operations but does
// not expose path segments, query strings, userinfo, or fragments. Those often
// carry tokens in webhook and callback URLs.
func RedactURLForLog(rawURL string) string {
	if rawURL == "" {
		return ""
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return "[invalid-url]"
	}
	if u.Scheme == "" || u.Host == "" {
		return "[invalid-url]"
	}
	return u.Scheme + "://" + u.Host
}

// SanitizeHTTPClientError removes request URLs from net/http client errors.
// url.Error includes the full URL, and webhook/callback URLs often carry query
// tokens, userinfo, or path secrets.
func SanitizeHTTPClientError(err error) string {
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		if urlErr.Err != nil {
			if _, ok := errors.AsType[*url.Error](urlErr.Err); ok {
				return SanitizeHTTPClientError(urlErr.Err)
			}
			return fmt.Sprintf("%s: %s", urlErr.Op, sanitizeHTTPClientRootError(urlErr.Err))
		}
		return urlErr.Op
	}
	if err == nil {
		return ""
	}
	return err.Error()
}

func sanitizeHTTPClientRootError(err error) string {
	if err == nil {
		return "request failed"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded.Error()
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "invalid header"):
		return "invalid header"
	case strings.HasPrefix(msg, "ssrf:"):
		return msg
	default:
		return "request failed"
	}
}
