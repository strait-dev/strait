# httputil

The guards for every outbound HTTP call to an address a customer chose: job endpoints, webhook
and event-source URLs, notification and log drain targets. A request to a private, loopback,
link-local or metadata address, or one that DNS rebinds there, is refused at validation time and again
at dial time. Metadata and link-local addresses are refused by every guard, whatever the
deployment allows. `dispatch`, `webhook`, `notification`, `logdrain`, the reaper and the API call
it; nothing outbound to a customer address bypasses it.

## Interface

- `Guard`: the policy of one kind of sender, which private destinations it may reach. `Strict()` (also
  the zero value) reaches none, `AllowPrivate(on)` is the `ALLOW_PRIVATE_ENDPOINTS` switch of a local or
  self-host deployment (every destination but the metadata and link-local ones when on), and
  `Allowing(list)` also lets an operator list through.
- `NewExternalTransport(guard)`: an HTTP transport that resolves the host itself, refuses every private
  answer the guard does not allow, and dials the vetted IP literal. `AllowPrivate(true)` tries each
  vetted answer until one connects, as a plain dialer would. Every guard except `AllowPrivate(true)` also
  holds a public destination to `CheckPublicPort` at dial time, because a name saved while resolving
  privately can resolve publicly later and a strict sender has no allowlist to skip the port list. It sets
  no proxy, so `HTTP_PROXY` never reroutes a call around the guard, and requires TLS 1.2 or newer.
- `Guard.Validate(ctx, raw)` and `Guard.ValidateViaList(ctx, raw)`: refuse an empty URL, a scheme other
  than http and https, a missing host, internal host names and their subdomains, ambiguous IP spellings
  (octal, short and integer forms), private IP literals, and names that resolve to private addresses. The
  lookup has its own deadline and ends with `ctx`, and leaves no goroutine of this package behind (it uses
  `LookupIPAddr`, because `LookupHost` waits for the DNS server after its context ended). `ValidateViaList` also says whether every address the
  URL can reach was admitted only because of the list, so a caller can skip its port list for it; a name
  with one public answer does not count. `AllowPrivate(true)` checks the scheme, the IP spelling, and the
  metadata rules, keeps no port list, and accepts a name that does not resolve yet.
- `Guard.ValidateWritten(raw)` and `Guard.ValidateWrittenWithPortList(raw)`: the checks of `Validate`
  that need no lookup (scheme, host name, IP spelling, IP literal), the second also holding a public
  destination to `CheckPublicPort` and leaving a private destination's port alone. The executor uses
  the port-list form for the `ENDPOINT_URL` override, so a failed lookup never changes where a run
  goes and a stored override cannot skip the API port policy.
- `Guard.ValidateHTTPS(ctx, raw)`: `Validate` for a URL that must be https and use a public port unless
  the operator allowlist admits the destination itself (the rotation webhook of an API key).
- `Guard.WithRequireTLS(true)` adds the https requirement to `Validate`, `ValidateViaList`,
  `ValidateWritten` and `ValidateWrittenWithPortList`; `URLIsHTTPS` checks the scheme and host without a
  lookup, for senders that recheck a stored destination.
- `CheckPublicPort(port)`: the ports a URL a project chose may name on a public destination.
- `ParsePrivateAllowlist(entries)` and `PrivateAllowlist`: the operator list of private destinations, for
  log drains only (`LOG_DRAIN_ALLOWED_PRIVATE_HOSTS`). The list takes host names, IPs, and CIDRs.
  Link-local, multicast, the unspecified addresses, and the cloud metadata addresses and names are never
  let through, and the dial-time check runs against the list on every dial. A nil list allows nothing.
- `WithoutRedirectLocation(base)`: a round tripper that strips `Location` from a 3xx answer, so an
  internal address in a redirect cannot reach a client error message.
- `RedactURLForLog(raw)` and `SanitizeHTTPClientError(err)`: log-safe forms of a URL and of a client
  error, with userinfo, query values and target addresses removed.
- `SetLookupHostForTest(fn)`: replaces the resolver in tests outside the package.

## Hides

The blocked ranges, name normalization, DNS timeouts, and the dial-time check.

## Seams

The resolver and the final dial are injected inside the package for tests. `AllowPrivate` is the one
switch a deployment has (`ALLOW_PRIVATE_ENDPOINTS`, for local and self-host work); inside the package it
is a list that allows everything but the metadata set, so there is one policy type and not a flag beside it.

## Edges

Imports the standard library only. Imported by `dispatch`, `worker`, `webhook`, `notification`,
`logdrain`, `clickhouse`, `scheduler` and `rest`, and by `cmd/strait`.

## Data

None.

## How it works

1. A URL is validated when it is stored, so a customer learns of a bad endpoint at once. The API
   asks the same guard its senders use, for every field that takes a URL.
2. At send time the transport's dialer resolves the name, refuses any private answer, and dials the
   IP it checked, so a name that changed between validation and delivery is still refused.
3. Redirects are not followed by the callers; a 3xx is an error and its `Location` is not repeated.

## Invariants and gotchas

- Both checks matter: the registration check is advice for the customer, the dial check is the
  guard. Never replace the transport with `http.DefaultTransport` or a client that honors proxy
  environment variables.
- Never log a customer URL as it is. Use `RedactURLForLog`; it can carry credentials in userinfo or the
  query.
- The blocked ranges include CGNAT, documentation, benchmarking, multicast and reserved space, and the
  IPv6 loopback, unique local and link-local ranges, and the IPv6 forms that carry an IPv4 address
  (IPv4-translated `::ffff:0:a.b.c.d`, NAT64, 6to4). Adding to the list is safe; removing from it is an
  auth-boundary change.
- A listed host name reaches any private answer except loopback, in any spelling (`::1`, IPv4-mapped,
  IPv4-compatible, IPv4-translated, NAT64, 6to4). Only an entry that lists a loopback address or range opens it. The
  unspecified addresses (`0.0.0.0`, `::`) are never dialable, because a dial to them reaches the local host.
- `::1` has the shape of an IPv4-compatible address but is IPv6 loopback, never read as `0.0.0.1`.
- `AllowPrivate(true)` is for self-hosted and test use. A deployment that serves untrusted customers never sets it.
- No guard reaches the metadata set (`ssrf_metadata.go`): all of `169.254.0.0/16` and `fe80::/10`, the
  Azure wire server, the Alibaba, Oracle, Google, AWS, Akamai and Scaleway addresses outside link-local,
  and the metadata host names. It is judged in every IPv6 form that carries an IPv4 address, including
  each RFC 6052 embedding inside `64:ff9b:1::/48`, and one such answer refuses a name. An entry must also
  be private to `isPrivateIP`. A NAT64 prefix of the network's own cannot be recognised. Code that needs
  those services for Strait's own credentials (the AWS SDK for KMS) does not use this package.

## Testing

Unit tests cover the range table, ambiguous spellings, DNS rebinding with an injected resolver,
deadlines, redirects (adversarial and sweep files), and the metadata set in every form, mode, and step
(`ssrf_metadata_test.go`). Scenario ID prefixes: `SEC`, `DISP` and `EVT`.

## Changing it

A new outbound path uses `NewExternalTransport` with a `Guard`, and its tests add a case to the SSRF sweep. A change
to the guard updates `docs/architecture/security.md` and `apps/docs/guides/security.mdx`.
