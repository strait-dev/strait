# Event outbox relay model

`Outbox.tla` models the events of one aggregate (one run): producers that take a `seq` before they
commit, relays that elect a leader and fence their passes and exports, the sinks, and a client of
the live updates. Model last confirmed against the code at `b1012b9d7`.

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
| A fenced-off old leader writes nothing to PostgreSQL | holds | holds for `exported_at` and `event_export_dead`; its ClickHouse rows can remain | not a database write |
| A leader that lost its session cannot fence off its successor | holds | | |
| A rolled back transaction yields no event | holds | holds | holds |

Delivery rows are also written exactly once per published event, and a relay that stops running at
any point, in or between passes, does not stop delivery: the database ends its session (30 s) and
its transaction (`DB_IDLE_IN_TRANSACTION_TIMEOUT`, 30 s by default, must be above 0). A successor
waits in `TakeFence` while a lost pass still holds the fence row, and goes on once it ends.

## Producers of one run are serialized

`seq` is assigned at insert, before commit. Order per aggregate therefore needs the producers of
one aggregate to hold a common lock before they insert. For a run, every producer is one statement
that writes the run's `runs` row and builds the event from the row it wrote, so it holds that row's
lock when the event takes its `seq`, and keeps it to commit:

- creation (`run.created`): the insert in `PrepareRunInsert`, `internal/store/run_sql.go`;
- moves (`run.state_changed`): the `UPDATE` that `RunMoveEffects` follows, used by
  `internal/store` and by the claim in `internal/queue/pgque_claim.go`;
- deletion (`run.deleted`): the `DELETE` in `runDeleteSQL`, `internal/store/run_sql.go`.

`OutboxFindingUnserializedProducers.cfg` shows what happens without it: the later `seq` commits and
is published, then the earlier one. This is by design, not a defect to fix in the relay: the doc
comment of `events.Publish` states the requirement. Only the crash test harness calls it today.

## Configurations

| File | Model | Checks | Result today |
|---|---|---|---|
| `Outbox.cfg` | the code | `TypeOK`, `NothingFromUncommitted`, `RowsExactlyOnce`, `RowsInOrder`, `FencedPassWritesNothing`, `FencedRelayWritesNothing`, `SuccessorKeepsFence`, `ClientNeverGoesBack`, `EveryEventDelivered` | holds, 207,541 distinct states |
| `OutboxAnalytics.cfg` | the code with the export loop | the same, `EveryEventDelivered` including analytics | holds, 33,724 states |
| `OutboxRealtime.cfg` | the code, no sink or Redis failure | the same safety, `FirstSentInOrder`, `EveryEventSent` | holds, 54,517 states |
| `OutboxClient.cfg` | the code, one failed Redis publish | `ClientNeverGoesBack` | holds, 7,152 states |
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
stops running (1 fault in the analytics configurations); 1 failed delivery; 3 attempts before an
event is given up on (10 in the code). Safety was also run once and held with 3 events (1.1 million
states) and with 3 relays (1.1 million states); liveness was not run at those sizes.

## What each action stands for

Line numbers are at the commit above.

| Action | Code |
|---|---|
| `Insert`, `End` | `InsertOutboxEvents`, `internal/store/event_outbox.go:110`, or a capture trigger, `migrations/000011_events_outbox.up.sql:131` to `240`; then the producer's commit or rollback |
| `TryLead` | `internal/events/relay.go:134`; `internal/store/event_outbox_listener.go:68` |
| `TakeFence` | `internal/events/relay.go:151`; `OutboxListener.TakeFence`, `internal/store/event_outbox_listener.go:81`; `AcquireOutboxFence`, `internal/store/event_outbox.go:153` |
| `Notice` | `TakeFence` or `Wait` fails, `internal/events/relay.go:151` and `172` |
| `Hold` | `holdFence`, `internal/events/relay.go:247`; `HoldOutboxFence`, `internal/store/event_outbox.go:166` |
| `List` | `ListPendingOutboxEvents`, `internal/store/event_outbox.go:186` |
| `Deliver` | `deliver` per event under a savepoint and the `blocked` aggregates, `internal/events/relay.go:263` to `278` |
| `Broadcast` | `r.broadcast`, `internal/events/relay.go:279`; `internal/events/sinks.go:479` |
| `Commit` | `MarkOutboxEvents`, `internal/events/relay.go:280`; `internal/store/event_outbox.go:252` |
| `BackoffElapses` | `next_attempt_at` set by `failure`, `internal/events/relay.go:310` |
| `ExportRead` | `export`, `internal/events/export.go:24`; the reading transaction of `exportPass`, `export.go:70` and `79` |
| `ExportMark` | `insertAnalytics`, `internal/events/export.go:112`; the marking transaction, `export.go:120` to `132` |
| `Applies` | `activityStreamOrder.admit`, `internal/api/activity_stream.go`; the client rule in `apps/docs/concepts/real-time.mdx` |
| `SessionEnds` | `idle_session_timeout`, `internal/store/event_outbox_listener.go:59`, or a lost connection |
| `TxEnds` | `idle_in_transaction_session_timeout`, `internal/store/pool.go:116`, or a lost connection |
| `Crash`, `Freeze`, `Thaw` | the process dies, or stops running and maybe resumes |

## Left out

Several aggregates and batches larger than the events at hand; the 500-event batch and the
keepalive between batches; cache invalidations and SLO wakes (both best effort); partitions and
pruning (`maintain` is not fenced; its statements are safe to repeat); `Event.ID` repeats;
`Relay.Drain` and `Relay.ExportPending`, which take the fence without the lock (no caller in
`cmd/strait` reaches it); what the sinks put in their rows, so ClickHouse can hold a row twice
(`run_analytics` is a `MergeTree`) after a relay is replaced or fails between its insert and its
mark; the delivery workers that send the rows to customers; the activity stream forgetting
aggregates it has not seen for a long time. Timeouts are not timed: a session or transaction can end
at any moment, which allows more than PostgreSQL does.
