# pgxslow

A `pgx.QueryTracer` that adds latency to queries that match a pattern, to simulate a slow
database.

## Interface

`New(rules...)` returns a `Tracer`. A `Rule` has a pattern (nil matches every query) and a
delay, `SetRules` replaces the rules while it runs, and `InjectedCount` and `TotalCount` say
what it did.

## Invariants and gotchas

The delay ends early when the query's context ends. No test outside this package uses it today.

## Testing

Unit tests in this package.
