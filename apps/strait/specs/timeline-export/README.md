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

## Batches that are written down

The code can put a row in ClickHouse twice: after a fault it inserts again. The `Fixed`
configurations model the design that ends this. The code does not have it yet.

1. One batch is open at a time. A transaction that holds the fence writes it down before it is sent:
   its id, its rows (or the bounds that give the same rows again), and the day its rows belong to.
2. The id is the dedupe token of the insert. A relay that finds an open batch sends that batch again,
   with the same id and the same rows.
3. A transaction that holds the fence marks the batch, closes it, and stores where the next one starts.
   Only then is the next batch cut.

The model kills a relay before, between and after these steps, loses answers, and lets a replaced
relay do its insert at any later time. `MarkedIsComplete` and `EveryRunIsExported` still hold, and:

| Property | Meaning |
|---|---|
| `EveryRowLandsOnce` | no run row and no timeline row is in ClickHouse twice |

### How many later inserts the token must survive

ClickHouse remembers the tokens of the last N inserts of each table, the one itself included
(`non_replicated_deduplication_window`, or `replicated_deduplication_window`). So a token survives
K later inserts when N is at least K + 1. K is the larger of:

- **the inserts other relays do to that table while an old relay is late with its own**, counted from
  the moment it read the batch. In the model this is `Late`: a send that more inserts overtook is
  dropped. `TimelineExportBrokenWindow.cfg` has N = K and fails;
- **the parts of one refused batch, less one**, since a retry sends the first part again after the last
  one landed: 499 for a batch of 500 events. `TimelineExportBrokenWindowParts.cfg` fails without it.

In the code `insertAnalytics` gives up after `exportTimeout`, 30 seconds, and one relay at a time
inserts new batches, one after the other. At 3 ms for an insert that is 10,000 inserts, so K is
10,000 and N at least 10,001. The 3 ms is an assumption: measure the fastest insert and set N from it. **The
default of N for a table that is not replicated is 0, which drops no repeat at all.** For a replicated
table it is 1,000, which is too small, and tokens also expire by age there.

The deadline has to hold for a process that was stopped and woke up, so check the clock right before the
insert. A request that ClickHouse already has when the deadline passes can still land. The room left in
N is what covers it.

### What the design must also do

- **The day is the day of the batch.** ClickHouse looks for a token inside one partition. The tables are
  partitioned by `inserted_at`, which is the clock of the insert, so a retry after midnight lands twice
  (`TimelineExportBrokenClockDay.cfg`). The insert has to send `inserted_at` from the batch.
- **Only a clear refusal splits a batch.** Today `insertAnalytics` sends the rows event by event after any
  error when the store answers a health check. When the first insert did land and only its answer was
  lost, the parts land again under their own tokens (`TimelineExportBrokenSplitOnDoubt.cfg`). An error that
  is not about the content, such as a timeout or a lack of memory, is an outage: the whole batch is sent again.
- **A refusal is about the content**, so that every relay gets the same answer for the same batch. The model
  assumes it.

Checked by hand on ClickHouse 25.8.33: the same token is dropped, also with other rows; a window of 3
survives 2 later inserts and not 3; the same token in another day partition lands; and without a window a repeat lands.
The daily tables that views fill were not checked. They have tokens and a window of their own.

## Actions

| Action | Code in `internal/events/export.go` |
|---|---|
| `Start` | `readExportBatch` |
| `InsertSummaries` | `insertAnalytics` of the run rows |
| `ReadPage` | `store.ListOutboxRunEvents` after the last row of the page before |
| `InsertPage` | `insertAnalytics` of `timelineRows` |
| `Mark` | `markExported`: a short page ends every run, a full one the runs ordered before its last row |
| `Fault` | an error from any of these, or the process dying |

With batches that are written down:

| Action | What it stands for |
|---|---|
| `Lead` | a relay takes the fence, also while the one before still runs |
| `WriteDown`, `PickUp` | a new batch is stored, or the open one is read again |
| `Send` | the insert of the whole batch: accepted, refused, failed, or landed with its answer lost |
| `SendApart` | after a refusal, the rows of one run with a token of their own |
| `TooLate` | the deadline of the insert |
| `MarkBatch` | the marks, the refused runs, the end of the batch and the start of the next, in one transaction |
| `Notice` | the fence refuses a replaced relay |
| `Kill` | the process dies |
| `Midnight` | the day changes |

## Configurations

| File | Expected |
|---|---|
| `TimelineExport.cfg` | holds |
| `TimelineExportRefused.cfg` | holds with a run whose timeline ClickHouse refuses |
| `TimelineExportBroken.cfg` | fails: a full page marks the run it ends inside |
| `TimelineExportBrokenCursor.cfg` | fails: the cursor moves on read and outlives the pass |
| `TimelineExportFixed.cfg` | holds, 44,510 distinct states: batches written down |
| `TimelineExportFixedRefused.cfg` | holds, 48,656 states: the same with a refused run |
| `TimelineExportFixedDeadline.cfg` | holds, 41,094 states: a smaller window with a shorter deadline |
| `TimelineExportBrokenNoToken.cfg` | fails: the insert has no token |
| `TimelineExportBrokenNewBatch.cfg` | fails: a retry gets a new batch id |
| `TimelineExportBrokenMarkFirst.cfg` | fails: the batch is marked before the insert |
| `TimelineExportBrokenLostPlace.cfg` | fails: the start of the next page is not stored, so a new leader cuts other pages |
| `TimelineExportBrokenWindow.cfg` | fails: the token is forgotten before a late relay is done |
| `TimelineExportBrokenWindowParts.cfg` | fails: the window is smaller than the parts of one batch |
| `TimelineExportBrokenClockDay.cfg` | fails: the partition is the day of the insert |
| `TimelineExportBrokenSplitOnDoubt.cfg` | fails: a batch is split after an answer that says nothing |

The `Fixed` configurations have two relays, three faults and one midnight. The first two also held with four faults.

The leader election is in [the outbox model](../outbox/README.md), which
also has the fence of the code as it is.

## Left out

Without `Written`, ClickHouse can hold a row twice after a fault, and the model does not check it.
Timeline rows written after a run's event was read are not modeled: a batch that stores only its bounds
can read such a row on a retry, and the token then drops it with the rest.
