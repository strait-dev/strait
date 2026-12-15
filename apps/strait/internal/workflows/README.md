# workflows

Owns code-first workflows: the registration of the workflows of one build at one customer
endpoint, and the trigger that creates a workflow run. A workflow run is a row of the table of
runs with kind workflow, pinned to the code version that was current when it was triggered. The
API calls this module for both; `internal/workers` registers the workflows a worker serves through
the store directly, with the same definition checks from `internal/domain`.

## Interface

`New(Config)` returns a `Service`. `Config.Store` and `Config.CheckURL` are required: `CheckURL`
is the SSRF guard of the server, and every endpoint address passes it before anything is stored.

- `Register(ctx, scope, req)` stores the workflows of one code version at one endpoint, all of
  them or none. A new code version adds a version row and becomes current; the same version
  again is a no-op, and the same version with another definition is `CodeCodeVersionConflict`.
  An old version becomes current again only with `Activate`. A new endpoint with no secret gets
  one, returned once in `RegisterReply.SigningSecret`. Changing the address or the secret of an
  endpoint or workflow that exists needs `MayChangeTargets`, which the API sets from the
  secrets:write permission.
- `Trigger(ctx, scope, req)` creates a queued run of the current version, by workflow id or
  slug. A repeated idempotency key within 24 hours returns the first run with fresh false. The
  payload is checked against the input schema of the version.

Both return an `*Error` with a code, an HTTP status and the field at fault: `CodeBadRequest`,
`CodeForbidden`, `CodeNotFound`, `CodeConflict` (a disabled or archived workflow),
`CodeURLNotAllowed`, `CodeTooLarge` and the protocol codes.

## Hides

The order of the locks, how a registration finds what it already stored, the encryption of
signing secrets, and the trigger key of a run.

## Seams

- `Config.CheckURL`: `httputil` in the server, a function that allows all in the tests.
- `Config.RunCreated`: called in the transaction of a new run. Nil today; the ready event of a
  workflow run is not sent yet. Hypothetical.

## Edges

Imports `store` and `domain`. Imported by `internal/api` and `cmd/strait`.

## Data

The tables of migration 990000 (`workflows`, `workflow_endpoints`, `workflow_versions`) through
`store`, plus `runs`, `trigger_keys`, `event_outbox` and `timers` for a run. Migration 990002
holds the tables of workflow events, which nothing writes yet.

## How it works

1. Register checks the protocol, the request and each definition, then asks the guard about the
   address, then stores it all in one transaction of the store.
2. Trigger checks the request, then the store locks the workflow and its current version,
   checks the input, claims the idempotency key, and inserts the run with its run.created event
   and its deadline timer.

## Invariants and gotchas

- A run keeps its version: a new code version changes only the runs triggered after it.
- A refused registration or trigger writes nothing: no run, no outbox row, no key.
- A project the scope does not reach answers not found, never forbidden.
- Payloads above the inline value limit are refused with `CodeTooLarge`; large values are not
  wired to workflow runs.
- An expired run keeps its idempotency key past the window, as a job run does.

## Testing

Unit tests use a store with no database for the refusals. Integration tests (tag integration)
start a database per test and prove the WFL rows of the coverage: registration, pinning, keys,
disabled workflows, other projects and the start window. A new run is recorded with wftrace and checked
with everystate conform against the first state of specs/workflowcall, and a deploy under a run against
specs/workflowversion: the run keeps its pin.

## Changing it

A change to a request or answer changes the route in `internal/api`, its OpenAPI, the protocol
schemas, and this README.
