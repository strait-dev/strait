# Event outbox relay model

`Outbox.tla` models the events of one aggregate (one run): producers that take a `seq` before they
commit, relays that elect a leader and fence their passes, and the sinks. Model last confirmed
against the code at `d87f58de7`.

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
| Events of one aggregate arrive in order | holds while producers of the aggregate are serialized, which all of today's are | not checked | holds for a client that drops repeated ids, until a publish fails or an event is given up on |
| A fenced-off old leader writes nothing | holds for passes | does not hold: findings 1 and 2 | does not hold: finding 3 |
| A rolled back transaction yields no event | holds | holds | holds |

Delivery rows are also written exactly once per published event, and a relay that stops running at
any point, in or between passes, does not stop delivery: the database ends its session (30 s) and
its transaction (`DB_IDLE_IN_TRANSACTION_TIMEOUT`, 30 s by default, must be above 0). A successor
waits in `takeFence` while a lost pass still holds the fence row, and goes on once it ends.

## Producers of one run are serialized

`seq` is assigned at insert, before commit. Order per aggregate therefore needs the producers of
one aggregate to hold a common lock before they insert. For a run, every producer in the code locks
the run's `job_run_state` row first and keeps it to commit:

- claims: `FOR UPDATE OF s SKIP LOCKED`, `internal/queue/pgque_claim.go:274` and `:533`;
- final states: `FOR UPDATE OF s`, `internal/store/runs.go:1561`, `:1683` and `:2932`;
- other moves: the `UPDATE` of the row itself;
- deletion: the row trigger `sync_job_run_state_from_job_runs` deletes the state row before the
  statement trigger writes `run.deleted`.

`OutboxFindingUnserializedProducers.cfg` shows what happens without it: the later `seq` commits and
is published, then the earlier one. Only the crash test harness calls `events.Publish` today. Its interface
says "events of one aggregate are delivered in the order they were published" without naming this
condition; say it there (and in the doc comment of `Publish`) before the first caller.

## Configurations

| File | Model | Checks | Result today |
|---|---|---|---|
| `Outbox.cfg` | the code | `TypeOK`, `NothingFromUncommitted`, `RowsExactlyOnce`, `RowsInOrder`, `FencedPassWritesNothing`, `EveryEventDelivered` | holds, 637,959 distinct states, about 30 s |
| `OutboxRealtime.cfg` | the code, no sink or Redis failure | the same safety, `FirstSentInOrder`, `EveryEventSent` | holds, 179,916 states |
| `OutboxAnalytics.cfg` | the code with the export loop | the safety above, `EveryEventDelivered` including analytics | holds, 107,029 states |
| `OutboxBroken*.cfg` | mutated | see below | must fail |
| `OutboxFinding*.cfg` | the code | one broken promise each | fail |
| `OutboxFixed.cfg` | the code plus the suggested fixes | every database promise | holds, 42,185 states |

`OutboxFixed.cfg` is not a description of the code.

The mutations:

- `OutboxBroken.cfg`: `HoldOutboxFence` without `FOR SHARE`. A successor raises the fence in the
  middle of a pass, and the old relay then marks events.
- `OutboxBrokenNoIdleTimeout.cfg`: no `idle_session_timeout`, as before `fdc6669df`. A frozen
  leader keeps the lock and nothing is delivered.
- `OutboxBrokenWatermark.cfg`: scan after the highest published `seq`. A lower `seq` that commits
  late is never delivered.

## Bounds

One aggregate; 2 events; 2 relays; 2 lost sessions, transactions or processes, and 1 relay that
stops running (1 fault in the analytics configurations); 1 failed delivery; 3 attempts before an
event is given up on (10 in the code). Safety was also run once and held with 3 events (3.2 million
states) and with 3 relays (6.1 million states); liveness was not run at those sizes.

## What each action stands for

Line numbers are at the commit above.

| Action | Code |
|---|---|
| `Insert`, `End` | `InsertOutboxEvents`, `internal/store/event_outbox.go:110`, or a capture trigger, `migrations/000011_events_outbox.up.sql:131` to `240`; then the producer's commit or rollback |
| `TryLead` | `internal/events/relay.go:133`; `internal/store/event_outbox_listener.go:68` |
| `TakeFence` | `takeFence`, `internal/events/relay.go:150`; `AcquireOutboxFence`, `internal/store/event_outbox.go:153` |
| `Notice` | `listener.Wait` fails, `internal/events/relay.go:171` |
| `Hold` | `HoldOutboxFence`, `internal/events/relay.go:233`; `internal/store/event_outbox.go:166` |
| `List` | `ListPendingOutboxEvents`, `internal/store/event_outbox.go:186` |
| `Deliver` | `deliver` per event under a savepoint and the `blocked` aggregates, `internal/events/relay.go:253` to `268` |
| `Broadcast` | `r.broadcast`, `internal/events/relay.go:269`; `internal/events/sinks.go:474` |
| `Commit` | `MarkOutboxEvents`, `internal/events/relay.go:270`; `internal/store/event_outbox.go:252` |
| `BackoffElapses` | `next_attempt_at` set by `failure`, `internal/events/relay.go:300` |
| `ExportRead`, `ExportMark` | `export`, `internal/events/export.go:23`; `exportPass`, `export.go:56` |
| `SessionEnds` | `idle_session_timeout`, `internal/store/event_outbox_listener.go:59`, or a lost connection |
| `TxEnds` | `idle_in_transaction_session_timeout`, `internal/store/pool.go:116`, or a lost connection |
| `Crash`, `Freeze`, `Thaw` | the process dies, or stops running and maybe resumes |

## Findings

None of these was reproduced against PostgreSQL; each follows from the code lines cited.

### 1. A replaced relay can raise the fence over its successor

`OutboxFindingLateFence.cfg`. Relay A takes the leader lock, and its session ends after `Listen`
and before `takeFence`. Relay B takes the lock. A then runs `takeFence` on a pool connection
(`internal/events/relay.go:150`), which does not care about the lost session, and publishes with
the current fence. B's next pass gets `errFenced`, drops its session and elects again. A notices
its own session is gone only at its next `Wait`.

Delivery rows stay exactly once and in order (passes are still one at a time), so the cost is an
extra election and a stretch where the relay without the lock publishes. The window is narrow.

Suggested fix: raise the fence on the listener session, so that a session that lost the lock cannot
do it.

### 2. The analytics export is not fenced

`OutboxFindingStaleExport.cfg`. The export goroutine runs while `r.leader` is true
(`internal/events/export.go:25`), and its second transaction marks rows without looking at the
fence (`export.go:112`). A relay that was replaced can insert its batch into ClickHouse and set
`exported_at`, or write `event_export_dead`, after another relay leads. Nothing is lost when the
insert succeeds. ClickHouse can get the rows twice (`run_analytics` is a `MergeTree`, which does
not drop repeats; an export pass that fails after its insert does that too). A replaced relay
whose ClickHouse refuses rows would move them to the dead table, and the new leader would not try
them.

Suggested fix: call `HoldOutboxFence` in the marking transaction. `maintain`
(`internal/events/relay.go:160`) is not fenced either; its statements are safe to repeat.

### 3. A relay whose pass is lost still sends its batch to Redis

`OutboxFindingStaleResend.cfg` and `OutboxFindingStaleResendUnseen.cfg`. Relay A lists an event
and stalls past both timeouts. Relay B publishes that event and a later one. A resumes and
`broadcast` (`internal/events/relay.go:269`) sends the older event again; only then does its
`MarkOutboxEvents` fail. The database holds nothing from A.

A client that drops repeated ids is unaffected, with two exceptions the model finds: a client that
subscribed after B's publishes sees an older state after a newer one; and if B's publish of the
older event failed (or B gave up on it), even a client connected all along sees it for the first
time after the newer one.

Suggested fix, if the order of live updates matters to a consumer: send `seq` in the message and
have the client ignore one lower than the last it applied for that run. This was not modelled.

## Left out

Several aggregates and batches larger than the events at hand; the 500-event batch and the
keepalive between batches; cache invalidations and SLO wakes (both best effort); partitions and
pruning; `Event.ID` repeats; `Relay.Drain`, which takes the fence without the lock (no caller in
`cmd/strait`); what the sinks put in their rows; the delivery workers that send the rows to
customers. Timeouts are not timed: a session or transaction can end at any moment, which allows
more than PostgreSQL does.
