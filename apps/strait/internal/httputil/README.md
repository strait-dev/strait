# httputil

The guards for every outbound HTTP call to an address a customer chose: job endpoints, webhook
and event-source URLs, notification and log drain targets. A request to a private, loopback,
link-local or metadata address, or one that DNS rebinds there, is refused at validation time and again
at dial time. `dispatch`, `webhook`, `notification`, `logdrain`, the reaper and the API call
it; nothing outbound to a customer address bypasses it.

## Interface

- `ValidateExternalURL(raw)` and `ValidateExternalURLContext(ctx, raw)`: refuse an empty URL, a scheme
  other than http and https, a missing host, internal host names and their subdomains, ambiguous IP
  spellings (octal, short and integer forms), private IP literals, and names that resolve to private
  addresses. The lookup has its own deadline.
- `SafeDialContext(allowPrivate)` and `NewExternalTransport(allowPrivate)`: resolve the host
  themselves, refuse every private answer, and dial the vetted IP literal. The transport sets no proxy,
  so `HTTP_PROXY` never reroutes a call around the guard, and requires TLS 1.2 or newer.
- `ParsePrivateAllowlist(entries)`, `ValidateExternalURLAllowing`, `ValidateExternalURLViaList`, and
  `NewExternalTransportAllowing`: the same checks with the private destinations of an operator list
  let through, for log drains only (`LOG_DRAIN_ALLOWED_PRIVATE_HOSTS`). The list takes host names, IPs,
  and CIDRs. Link-local, multicast, and the cloud metadata addresses and names are never let through,
  and the dial-time check runs against the list on every dial. A nil list is the plain guard.
- `WithoutRedirectLocation(base)`: a round tripper that strips `Location` from a 3xx answer, so an
  internal address in a redirect cannot reach a client error message.
- `RedactURLForLog(raw)` and `SanitizeHTTPClientError(err)`: log-safe forms of a URL and of a client
  error, with userinfo, query values and target addresses removed.
- `SetLookupHostForTest(fn)`: replaces the resolver in tests outside the package.

## Hides

The blocked ranges, name normalization, DNS timeouts, and the dial-time check.

## Seams

The resolver and the final dial are injected inside the package for tests. `allowPrivate` is the
one switch a deployment has (`ALLOW_PRIVATE_ENDPOINTS`, for local and self-host work).

## Edges

Imports the standard library only. Imported by `dispatch`, `worker`, `webhook`, `notification`,
`logdrain`, `clickhouse`, `scheduler` and `api`, and by `cmd/strait`.

## Data

None.

## How it works

1. A URL is validated when it is stored, so a customer learns of a bad endpoint at once.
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
  IPv6 loopback, unique local and link-local ranges. Adding to the list is safe; removing from it is an
  auth-boundary change.
- A listed host name reaches any private answer except loopback, in any spelling (`::1`, IPv4-mapped,
  IPv4-compatible, NAT64, 6to4). Only an entry that lists a loopback address or range opens it. The
  unspecified addresses (`0.0.0.0`, `::`) are never dialable, because a dial to them reaches the local host.
- `allowPrivate` is for self-hosted and test use. A deployment that serves untrusted customers never sets it.

## Testing

Unit tests cover the range table, ambiguous spellings, DNS rebinding with an injected resolver,
deadlines, and redirects (adversarial and sweep files). Scenario prefix: `SSRF`.

## Changing it

A new outbound path uses `NewExternalTransport`, and its tests add a case to the SSRF sweep. A change
to the guard updates `docs/architecture/security.md` and `apps/docs/guides/security.mdx`.
