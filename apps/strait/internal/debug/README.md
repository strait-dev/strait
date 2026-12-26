# debug

Two things for finding out what went wrong: the redaction of debug bundles, and the diagnostic HTTP
routes of a running server (a statsviz page for live runtime charts and the standard `pprof`
handlers). The store reads the parts of a bundle (`ReadDebugBundle`), `WriteBundle` redacts and writes
them, and the API handler `handleReadDebugBundle` serves the result.

## Interface

- `Redact(r, part)`: a copy of any part of a debug bundle that the reader may see. It keeps counts and
  order and does not change the part.
- `WriteBundle(out, parts, r)`: writes a run's bundle as one `domain.DebugBundle` in JSON, whose
  `schema_version` goes up when a field leaves it or changes its meaning. It holds one row
  in memory at a time. After an error the text is not a whole JSON document. `MaxBundleSize` bounds the
  rows; what is past it is left out and named in `truncated`.
- `NewRedactor(Policy)`: the redactor of one reader and one project. `Policy` takes the reader
  (`ReaderSupport`, `ReaderProject`), `ValuesAllowed`, the project's hash key, its hidden fields and its
  opened sealed values, which `GetProjectRedaction` of the store returns.
- `MountDebugRoutes(r chi.Router)`: `GET /debug/statsviz/` and `/debug/statsviz/ws`. A failure to build
  the server is logged and mounts nothing.
- `MountPprofRoutes(r chi.Router)`: the standard library `pprof` endpoints.

## Hides

How a secret is found: the sealed values, the secret formats of the Record, URLs, header lines and
JSON held in strings. How statsviz is constructed (`newStatsvizServer` is a variable so tests can fail
it).

## Seams

None.

## Edges

Imports `store`, `crypto` and `domain`, and `chi` and `statsviz`. Imported by `internal/rest` and
`cmd/strait`. It may not import `bundle`, so it hides the parts of a URL itself.

## Data

None.

## How it works

Redaction goes by Go type, so a part added later is covered before anyone writes a rule for it:

| In the part | What the reader gets |
|---|---|
| A secret format, a sealed value, the user, query values and fragment of a URL, a header value | A hash, always |
| Tag values, the idempotency and concurrency key of a run, and the path of an absolute URL | Support without `ValuesAllowed` gets a hash |
| The error of a run, an attempt or a step, and the message of a declared error | The kind of failure and a hash of the text |
| JSON values, other string maps and event messages | For the project, and for support with `ValuesAllowed`: the value, with its hidden fields as hashes. For support: a hash |
| The key of a large value | Support without `ValuesAllowed` gets a hash, because the key leads to the raw value |
| Any other string | The text, without what the first row names |
| A field with the JSON tag `-` | Nothing |
| Bytes, interfaces, unexported fields | `Redact` returns an error |

A hash is `hmac-sha256:` and the result of `HashHiddenField` under the project's key, so equal values
of one project have equal hashes, and a guess cannot be tested without the key.

The diagnostic routes:

1. `internal/rest/routes.go` mounts the statsviz routes behind `internalSecretAuth` when
   `DEBUG_STATSVIZ` is true, and the profiling routes when `profilingAPIEnabled` allows them
   (`PROFILING_*` settings, `internal/rest/pprof_security.go`).
2. A request must carry the management secret; the handlers add no authentication of their own.

## Invariants and gotchas

- No policy turns redaction off, and the zero `Policy` is the strictest one. Do not add a parameter
  that a request can set.
- Give every part of a bundle to `Redact`, also one that looks harmless.
- The parts of a `DebugBundleParts` are queries of one open transaction. Walk them in turn, and do
  nothing slow in between: the API writes to a file and sends that after the transaction has ended.
- The small parts are written first, so that a bundle that reaches its size still has them.
- A sealed value shorter than 8 bytes is hidden only where it is a whole value, and one shorter than 4
  bytes is not looked for: "1" is in every text. A value that was changed since the run is not known
  any more; its format or its place can still hide it.
- A secret in the path of a URL is found only by its format or as a sealed value.
- The diagnostic routes expose process internals. Never mount them without the internal secret, and
  never turn them on by default in production; `internal/rest/pprof_security.go` holds the gate for pprof.

## Testing

`redact_fuzz_test.go` builds runs with secrets in every string and checks that none comes out and that
counts and order stay. `bundle_test.go` covers errors and the size in `WriteBundle`.
`internal/rest/debug_bundle_integration_test.go` and the two files next to it read bundles over the API
and measure the memory of a full one.
Unit tests build the routes with a fake statsviz constructor and check the failure path.
`internal/rest` tests check the gate and the secret.

## Changing it

A new part is a field of `domain.DebugBundle` and of `store.DebugBundleParts`, and a `writePart` call. It
needs a rule in `copyOfStruct` only when its type does not say what a field means, such as
an error text in a plain string. Add the type to the generator of the property tests.
A new diagnostic route goes through the same gate in `internal/rest`, and a new setting through
`internal/config`, `.env.example` and the environment variable page.
