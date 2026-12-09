# dbscan

Row scanning helpers shared by the store and the queue: they turn one selected row into a
`domain.JobRun` and turn empty Go values into SQL `NULL`. The `store` package and the queue's claim
statement both read run rows, and keeping the scan in one place keeps their column order equal.

## Interface

- `Scanner`: satisfied by `pgx.Row` and `pgx.Rows`.
- `ScanRun`, `ScanRunWithCacheVersion`, `ScanClaimedRun`, `ScanQueueClaimedRun`: each reads the run
  columns in a fixed order and one or two extra trailing columns (cache version, claim generation,
  or whether no cost budget applied when the queue claimed the run).
- `NilIfEmptyString`, `NilIfEmptyRawMessage`, `NilIfZeroInt`, `NilIfZeroInt64`,
  `NilIfEmptyIntSlice`: use them in an insert so an empty value is stored as `NULL`.

## Hides

How nullable columns are mapped to pointers and zero values, and how JSON columns are decoded.

## Seams

None.

## Edges

Imports `domain`. Imported by `store` and `queue`.

## Data

None. It reads the `runs` columns its callers select.

## How it works

1. A caller selects the run column list its package keeps next to the scan.
2. It passes the row to a `Scan*` function, which fills a `domain.JobRun` and decodes the JSON and
   nullable columns.

## Invariants and gotchas

- The column order is a contract between this package and every `SELECT` that feeds it. Adding a column
  to `runs` means adding it to the scan and to each select list in the same change; the tests of
  `store` and `queue` fail on a mismatch.
- A claimed run carries its `ClaimGeneration`: the fence every later write of that claim must send.
  Do not scan a claimed row with `ScanRun`.
- Do not add behavior here. A helper that decides something about a run belongs in `domain`.

## Testing

Unit tests scan with fake rows. The real columns are exercised by the store and queue integration
tests.

## Changing it

A new run column changes `domain.JobRun`, the migration, this scan, every select list that uses it,
and the run documentation in `docs/architecture/run-lifecycle.md` when it changes a move.
