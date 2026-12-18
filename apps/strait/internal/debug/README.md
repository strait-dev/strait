# debug

Two things for finding out what went wrong: the redaction of debug bundles, and the diagnostic HTTP
routes of a running server (a statsviz page for live runtime charts and the standard `pprof`
handlers). The store reads the parts of a bundle (`GetDebugBundle`) and the API handler
`handleGetDebugBundle` serves them; everything it serves goes through `Redact`.

## Interface

- `Redact(r, part)`: a copy of any part of a debug bundle that the reader may see. It keeps counts and
  order and does not change the part.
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

Imports `store`, `crypto` and `domain`, and `chi` and `statsviz`. Imported by `internal/api` and
`cmd/strait`. It may not import `bundle`, so it hides the parts of a URL itself.

## Data

None.

## How it works

Redaction goes by Go type, so a part added later is covered before anyone writes a rule for it:

| In the part | What the reader gets |
|---|---|
| A secret format, a sealed value, the user, query values and fragment of a URL, a header value | A hash, always |
| The error of a run and the message of a declared error | The kind of failure and a hash of the text |
| JSON values, string maps (but not tags) and event messages | For the project, and for support with `ValuesAllowed`: the value, with its hidden fields as hashes. For support: a hash |
| The key of a large value | Support without `ValuesAllowed` gets a hash, because the key leads to the raw value |
| Any other string | The text, without what the first row names |
| A field with the JSON tag `-` | Nothing |
| Bytes, interfaces, unexported fields | `Redact` returns an error |

A hash is `hmac-sha256:` and the result of `HashHiddenField` under the project's key, so equal values
of one project have equal hashes, and a guess cannot be tested without the key.

The diagnostic routes:

1. `internal/api/routes.go` mounts the statsviz routes behind `internalSecretAuth` when
   `DEBUG_STATSVIZ` is true, and the profiling routes when `profilingAPIEnabled` allows them
   (`PROFILING_*` settings, `internal/api/pprof_security.go`).
2. A request must carry the management secret; the handlers add no authentication of their own.

## Invariants and gotchas

- No policy turns redaction off, and the zero `Policy` is the strictest one. Do not add a parameter
  that a request can set.
- Give every part of a bundle to `Redact`, also one that looks harmless.
- A sealed value shorter than 8 bytes is hidden only where it is a whole value, and one shorter than 4
  bytes is not looked for: "1" is in every text. A value that was changed since the run is not known
  any more; its format or its place can still hide it.
- A secret in the path of a URL is found only by its format or as a sealed value.
- The diagnostic routes expose process internals. Never mount them without the internal secret, and
  never turn them on by default in production; `internal/api/pprof_security.go` holds the gate for pprof.

## Testing

`redact_fuzz_test.go` builds runs with secrets in every string and checks that none comes out and that
counts and order stay. `internal/api/debug_bundle_integration_test.go` reads a bundle over the API.
Unit tests build the routes with a fake statsviz constructor and check the failure path.
`internal/api` tests check the gate and the secret.

## Changing it

A new part needs a rule in `copyOfStruct` only when its type does not say what a field means, such as
an error text in a plain string. Add the type to the generator of the property tests.
A new diagnostic route goes through the same gate in `internal/api`, and a new setting through
`internal/config`, `.env.example` and the environment variable page.
