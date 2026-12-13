# debug

The diagnostic HTTP routes of a running server: a statsviz page for live runtime charts and the
standard `pprof` handlers. They are mounted by `internal/api` only when the configuration asks for
them and the request carries the internal secret. The debug bundle of one run is not here; it is
built by the API handler `handleGetDebugBundle`.

## Interface

- `MountDebugRoutes(r chi.Router)`: `GET /debug/statsviz/` and `/debug/statsviz/ws`. A failure to build
  the server is logged and mounts nothing.
- `MountPprofRoutes(r chi.Router)`: the standard library `pprof` endpoints.

## Hides

How statsviz is constructed (`newStatsvizServer` is a variable so tests can fail it).

## Seams

None.

## Edges

Imports `chi` and `statsviz` only. Imported by `internal/api` and `cmd/strait`.

## Data

None.

## How it works

1. `internal/api/routes.go` mounts the statsviz routes behind `internalSecretAuth` when
   `DEBUG_STATSVIZ` is true, and the profiling routes when `profilingAPIEnabled` allows them
   (`PROFILING_*` settings, `internal/api/pprof_security.go`).
2. A request must carry the management secret; the handlers add no authentication of their own.

## Invariants and gotchas

- These routes expose process internals. Never mount them without the internal secret, and never turn
  them on by default in production; `internal/api/pprof_security.go` holds the gate for pprof.
- Keep this package free of product imports so a diagnostic page cannot depend on server state.

## Testing

Unit tests build the routes with a fake statsviz constructor and check the failure path.
`internal/api` tests check the gate and the secret.

## Changing it

A new diagnostic route goes through the same gate in `internal/api`, and a new setting through
`internal/config`, `.env.example` and the environment variable page.
