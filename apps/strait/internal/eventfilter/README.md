# eventfilter

The match rule of an event trigger: a small JSON filter that decides whether an event payload
starts a run or satisfies a wait. `internal/api` validates a filter when it is written and
evaluates it when an event is dispatched or sent to a waiting step.

## Interface

- `Eval(filter, payload json.RawMessage) (bool, error)`: true when every condition holds (AND). A nil
  or `null` filter matches everything. An unparsable payload or a payload over 1 MiB is an error.
- `Validate(filter json.RawMessage) error`: reports why `Eval` would refuse the filter, whatever the
  payload. Call it where a filter is written.
- The filter is `{"eq": [[path, value], ...], "ne": [[path, value], ...], "has": [path, ...]}`. A path
  is dot separated into nested objects. Values compare as strings.

## Hides

How values are rendered to strings, path traversal, and the limits.

## Seams

None. It is pure: no clock, no network, no store.

## Edges

Imports the standard library only. Imported by `internal/api` and `cmd/strait`.

## Data

None.

## How it works

1. `parseFilter` decodes the filter and refuses one over its limits.
2. `Eval` decodes the payload and checks `eq`, then `ne`, then `has`, returning at the first failure.

## Invariants and gotchas

- Limits keep a hostile filter cheap: 64 KiB of filter, 256 conditions, paths of at most 32 segments
  and 512 bytes, and 1 MiB of payload. Raising one is a security change.
- A missing field renders as `<nil>`, so `eq` on it fails (unless the value is `<nil>`) and `ne` passes.
- Values compare as strings: `1` and `"1"` are equal. Do not add numeric rules without a migration plan
  for the filters customers already stored.

## Testing

Unit tests, including fuzz and adversarial filters. Scenario ID prefix: `SEC`.

## Changing it

A new operator changes `FilterExpr`, `Validate`, the user docs (`apps/docs/concepts/event-triggers.mdx`)
and the OpenAPI schema of the trigger routes.
