# Timeline export model

`TimelineExport.tla` models one batch of the relay's analytics export: the run rows, then the
timelines of the same runs read in pages ordered by run, and the mark of each run's event. Three
runs, the first with three timeline rows, pages of two, and two faults.

```sh
cd apps/strait
everystate -config specs/timeline-export/TimelineExport.cfg specs/timeline-export/TimelineExport.tla
```

## Promise

A run whose event is marked exported has its run row and every timeline row in ClickHouse, unless
the run is in `event_export_dead`; and every run is exported in the end. A fault gives up the pass
and keeps what was marked.

## Actions

| Action | Code in `internal/events/export.go` |
|---|---|
| `Start` | `readExportBatch` |
| `InsertSummaries` | `insertAnalytics` of the run rows |
| `ReadPage` | `store.ListOutboxRunEvents` after the last row of the page before |
| `InsertPage` | `insertAnalytics` of `timelineRows` |
| `Mark` | `markExported`: a short page ends every run, a full one the runs ordered before its last row |
| `Fault` | an error from any of these, or the process dying |

## Configurations

| File | Expected |
|---|---|
| `TimelineExport.cfg` | holds |
| `TimelineExportRefused.cfg` | holds with a run whose timeline ClickHouse refuses |
| `TimelineExportBroken.cfg` | fails: a full page marks the run it ends inside |
| `TimelineExportBrokenCursor.cfg` | fails: the cursor moves on read and outlives the pass |

The fence and the leader election are in [the outbox model](../outbox/README.md), which still holds
for the first and last read of a batch.

## Left out

ClickHouse can hold a row twice after a fault. Timeline rows written after a run's event was read
are not modeled.
