# Event outbox relay model

`Outbox.tla` models the events of one or two aggregates (runs): producers that take a `seq` before
they commit, relays that elect a leader and fence their passes and exports, a batch in which an event
fails, and a client of the live updates.

A row of a sink here means the row, or the note that the sink is owed it, which commits in its place.
A sink that cannot take its rows does not fail the event; [sinkowed](../sinkowed/README.md) models that. An event
fails here when it cannot go to any sink: Redis refused the cache barrier of a permission change, or its
rows cannot be built.

```sh
cd apps/strait
everystate -workers auto -config specs/outbox/Outbox.cfg specs/outbox/Outbox.tla
```

## Promises

Taken from [the events README](../../internal/events/README.md) and the code, and what the model
says about each:

| Promise | Delivery rows (webhook, notification, audit) | Analytics | Redis live updates |
|---|---|---|---|
| Every committed event reaches the sink at least once | holds; an event is given up on after 10 failed tries (by design) | holds; a refused row goes to `event_export_dead` | does not hold: an event is marked published although Redis refused it (by design) |
| Events of one aggregate arrive in order | holds while producers of the aggregate are serialized, which `events.Publish` requires | not checked | a replaced relay can send an older event again (by design); a client that ignores a lower `seq` never goes back |
| A fenced-off old leader writes nothing to PostgreSQL | holds | holds for `exported_at` and `event_export_dead`; its ClickHouse rows can remain, and its successor's batch drops them as a repeat | not a database write |
| A leader that lost its session cannot fence off its successor | holds | | |
| A rolled back transaction yields no event | holds | holds | holds |
| An event that fails as a whole holds back its own aggregate only, and only it counts an attempt | holds | not checked | |

Delivery rows are also written exactly once per published event, and a relay that stops running at
any point, in or between passes, does not stop delivery: the database ends its session (30 s) and
its transaction (`DB_IDLE_IN_TRANSACTION_TIMEOUT`, 30 s by default, must be above 0). A successor
waits in `TakeFence` while a lost pass still holds the fence row, and goes on once it ends.

## An export that writes its batches down

`OutboxFixedExport.cfg` models the export as the code does it (`writeDown`, `send` and `closeBatch` in
`internal/events/export.go`). The other configurations leave the token out. The export writes a batch down under
the fence before it sends it, sends it with its id as the dedupe token, and closes it in the transaction that
marks its events. `ExportedOnce` then holds next to `ExportedHasRow` and `EveryEventDelivered`, for a relay
that is killed at any step, one that stops running and wakes up later, and an insert whose answer is lost.
ClickHouse never forgets a token in this model. How many it must remember, the pages of the timelines, the
refused rows and the day partitions are in [timeline-export](../timeline-export/README.md).

| Action | What it stands for |
|---|---|
| `BatchRead` | one transaction with the fence: read the open batch, or write a new one down |
| `BatchInsert` | the insert with the token, outside any transaction; it can fail, or land with its answer lost |
| `BatchMark` | one transaction with the fence: mark the events and close the batch |

## Producers of one run are serialized

`seq` is assigned at insert, before commit. Order per aggregate therefore needs the producers of
one aggregate to hold a common lock before they insert. For a run, every producer is one statement
that writes the run's `runs` row and builds the event from the row it wrote, so it holds that row's
lock when the event takes its `seq`, and keeps it to commit:

- creation (`run.created`): the insert of `PrepareRunInsert` and `InsertRuns`, `internal/store/run_intake.go`;
- moves (`run.state_changed`): the `UPDATE` that `RunMoveEffects` follows, used by
  `internal/store` and by the claim in `internal/queue/pgque_claim.go`;
- deletion (`run.deleted`): the `DELETE` in `runDeleteSQL`, `internal/store/run_sql.go`.

A pipeline run is serialized the same way: its events come from a trigger on `runs`
for kind `pipeline`, so the statement that changes the row holds its lock when the event takes its
`seq`. The webhook deliveries and analytics rows of a pipeline run are sinks of those events, which
the model covers as any delivery row and export; no action or promise changes for them.

`OutboxFindingUnserializedProducers.cfg` shows what happens without it: the later `seq` commits and
is published, then the earlier one. This is by design, not a defect to fix in the relay: the doc
comment of `events.Publish` states the requirement. Only the crash test harness calls it today.

## Configurations

| File | Model | Checks | Result today |
|---|---|---|---|
| `Outbox.cfg` | the code | `TypeOK`, `NothingFromUncommitted`, `RowsExactlyOnce`, `RowsInOrder`, `FailureIsolated`, `FencedPassWritesNothing`, `FencedRelayWritesNothing`, `SuccessorKeepsFence`, `ClientNeverGoesBack`, `EveryEventDelivered` | holds, 260,341 distinct states |
| `OutboxAnalytics.cfg` | the code with the export loop, one event with an analytics row and one without | the same, `ExportedHasRow`, `EveryEventDelivered` including analytics | holds, 19,210 states |
| `OutboxRealtime.cfg` | the code, no sink or Redis failure | the same safety, `FirstSentInOrder`, `EveryEventSent` | holds, 54,517 states |
| `OutboxClient.cfg` | the code, one failed Redis publish | `ClientNeverGoesBack` | holds, 7,152 states |
| `OutboxBulk.cfg` | the code with two aggregates in a batch and a failed write | the delivery row promises, `FailureIsolated`, `ClientNeverGoesBack`, `EveryEventDelivered` | holds, 25,928 states |
| `OutboxFixedExport.cfg` | the export with batches that are written down, two events with rows | the same as `OutboxAnalytics.cfg`, `ExportedOnce` | holds, 61,519 states |
| `OutboxBroken*.cfg` | mutated | see below | must fail |
| `OutboxFinding*.cfg` | the code | a promise the code does not make | fail, by design |

The mutations, each removing one guard of the code:

- `OutboxBroken.cfg`: `HoldOutboxFence` without `FOR SHARE`. A successor raises the fence in the
  middle of a pass, and the old relay then marks events.
- `OutboxBrokenFenceOnPool.cfg`: the fence raised on a pool connection. A relay whose session ends
  after `Listen` raises it over the relay that took the lock, which then gets `errFenced`.
- `OutboxBrokenUnfencedExport.cfg`: an export that does not hold the fence. A replaced relay sets
  `exported_at`, or writes `event_export_dead`, for the batch it had read.
- `OutboxBrokenClientById.cfg`: a client that drops repeated ids and ignores `seq`. One publish to
  Redis fails, and a replaced relay's resend shows the client an older event after a newer one.
- `OutboxBrokenNoIdleTimeout.cfg`: no `idle_session_timeout`, as before `fdc6669df`. A frozen
  leader keeps the lock and nothing is delivered.
- `OutboxBrokenWatermark.cfg`: scan after the highest published `seq`. A lower `seq` that commits
  late is never delivered.
- `OutboxBrokenBulkIsolation.cfg`: one event that fails fails the batch. Every event of the
  batch counts an attempt and waits.
- `OutboxBrokenExportAtPublish.cfg`: the publishing pass marks every event exported, one that has
  an analytics row too. Its row is never written.
- `OutboxBrokenBulkOrder.cfg`: a pass that delivers the events behind the one that failed. The
  failed one is later delivered after a newer one of its aggregate.
- `OutboxBrokenExportNoToken.cfg`, `OutboxBrokenExportNewBatch.cfg`, `OutboxBrokenExportMarkFirst.cfg`: the
  design above with no token, with a new batch on a retry, or with the mark before the insert. The first two
  put a row in ClickHouse twice. The last one marks an event whose row is not there.

The failures that are by design:

- `OutboxFindingGivenUp.cfg`: after the last attempt an event is marked failed and reaches no sink.
  Holding it forever would hold back its aggregate. It is kept 14 days and alerted on.
- `OutboxFindingRedisBestEffort.cfg`: a Redis outage must not hold back delivery rows, so an event
  is marked published although Redis refused it. A client reads current state when it reconnects.
- `OutboxFindingStaleResend.cfg`: a relay that lists a batch and stalls past both timeouts still
  sends it to Redis after its successor has published. No database transaction covers a Redis
  publish. The message carries `seq`, and consumers ignore a lower one per aggregate.
- `OutboxFindingUnserializedProducers.cfg`: see the section above.

`ClientNeverGoesBack` is about a client that was connected all along, and follows from the client's
rule. The model shows that the rule is needed. A client that connects after the successor's
publishes has no `seq` to compare an old resend with, and the model does not cover it.

## Bounds

One aggregate; 2 events; 2 relays; 2 lost sessions, transactions or processes, and 1 relay that
stops running (1 fault in the analytics configurations); 1 failed write; 3 attempts before an
event is given up on (10 in the code). `OutboxBulk.cfg` and the bulk mutations have 2 aggregates
and 3 events, with 1 fault and no relay that stops. Safety was also run once and held for the bulk
model with 4 events and 2 failed writes (330,718 states) and with 3 events, 2 faults and 1 stopped
relay (2,804,144 states), and for `OutboxFixedExport.cfg` with 2 faults (272,639 states). Liveness at that last size does not fit in 8 GB. Safety with 3 relays was
run once before the bulk write was added.

## What each action stands for

| Action | Code |
|---|---|
| `Insert`, `End` | `InsertOutboxEvents`, `internal/store/event_outbox.go`, or a capture trigger, `migrations/000011_events_outbox.up.sql:131` to `240`; then the producer's commit or rollback |
| `TryLead` | `Relay.awaitLeadership`, `internal/events/relay.go`; `internal/store/event_outbox_listener.go:70` |
| `TakeFence` | `Relay.session`, `internal/events/relay.go`; `OutboxListener.TakeFence`, `internal/store/event_outbox_listener.go:83`; `AcquireOutboxFence`, `internal/store/event_outbox.go` |
| `Notice` | `TakeFence` fails in `Relay.session` or `Wait` in `Relay.lead`, `internal/events/relay.go` |
| `Hold` | `holdFence`, `internal/events/relay.go`; `HoldOutboxFence`, `internal/store/event_outbox.go` |
| `List` | `ListPendingOutboxEvents`, `internal/store/event_outbox.go`; `admit` and `plan`, `internal/events/plan.go` |
| `Bulk` | `Relay.settle` finds an event that fails, or none, then `Relay.deliver` writes the rows of the rest, `internal/events/relay.go` |
| `Fallback` | the `blocked` aggregates in `Relay.settle`, and `Relay.deliverApart` when a sink refuses the rows, `internal/events/relay.go` |
| `Broadcast` | `Relay.broadcast`, `internal/events/sinks.go`, called by `Relay.deliver` |
| `Commit` | `MarkOutboxEvents`, `internal/store/event_outbox.go`, called by `Relay.deliver`. With analytics, an event the export would only mark (`exportsNothing`, `internal/events/export.go`) is marked exported in the same write; `NoRow` is those events |
| `BackoffElapses` | `next_attempt_at` set by `failure`, `internal/events/relay.go` |
| `ExportRead` | `export` and `exportBacklog`, `internal/events/export.go`; the reading transaction of `exportPass`, `writeDown` |
| `ExportMark` | `send`, `internal/events/export.go`; the marking transaction, `closeBatch` |
| `Applies` | `activityStreamOrder.admit`, `internal/rest/activity_stream.go`; the client rule in `apps/docs/concepts/real-time.mdx` |
| `SessionEnds` | `idle_session_timeout`, `internal/store/event_outbox_listener.go:61`, or a lost connection |
| `TxEnds` | `idle_in_transaction_session_timeout`, `internal/store/pool.go:116`, or a lost connection |
| `Crash`, `Freeze`, `Thaw` | the process dies, or stops running and maybe resumes |

## Left out

More than two aggregates and batches larger than the events at hand; the log drain's bound on a pass; the
500-event batch and the
keepalive between batches; the leader's session ending its drain after a pass that read less than a
batch (the wake notification and the poll bring the next pass; the model lets a pass run whenever
an event is due, which covers any such pacing); cache invalidations and SLO wakes (both best effort); partitions and
pruning (`maintain` is not fenced; its statements are safe to repeat); `Event.ID` repeats;
`Relay.Drain` and `Relay.ExportPending`, which take the fence without the lock (no caller in
`cmd/strait` reaches it); what the sinks put in their rows, and the token
that keeps ClickHouse from holding a row twice, except in `OutboxFixedExport.cfg`; the delivery workers that send the rows to customers; the activity stream forgetting
aggregates it has not seen for a long time. Timeouts are not timed: a session or transaction can end
at any moment, which allows more than PostgreSQL does.
