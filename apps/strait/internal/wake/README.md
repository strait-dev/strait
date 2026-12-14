# wake

Wake owns the notification that tells a listener a committed transaction left work for it: events
for the outbox relay, queued runs for idle executors, due webhook deliveries for the delivery
worker, due notifications for the notification worker, fed runs for the log drain, a timer due soon
for the timer leader, a run due soon for the leader that releases due runs. `cmd/strait` hooks the
server's pool with it, so every writer is covered without calling it. `store`, `queue`, and
`cmd/strait` take the channel names.

## Interface

- `New(logger) *Waker`: the wake sender of one node.
- `Waker.Instrument(cfg *pgxpool.Config)`: makes the pool's connections report the wakes their
  committed transactions owe. Call it after the pool's tracer and notice handler are set; it
  keeps both. A pool that is not instrumented still writes, and its work waits for a poll.
- `Waker.Run(ctx, db Execer)`: sends what is owed until `ctx` ends, then once more. Call it
  once. Stop it after the writers and before the pool closes.
- `NewNodes(logger) *Nodes`: wakes single processes. `Nodes.Wake(channel)` never blocks, and
  `Nodes.Run(ctx, db)` sends, with at most one notification under way and one per channel in it. A
  notification that fails is dropped: whoever is woken polls the row it is about. One that panics is logged and dropped too.
- `NodeChannel(role, id)`: the channel of one process, for any id. Engines and gateways use it for
  worker tasks ([workers](../workers/README.md#sending-a-task-to-another-process)).
- `Outbox`, `RunQueue`, `WebhookQueue`, `LogDrainQueue`, `NotificationQueue`, `Timers`, and
  `DueRuns`: the channels.

A notification is a hint, sent at least once per committed transaction that owes one unless the
node dies first. Every listener polls as well.

## Hides

How a commit is detected, the coalescing, and how the notification is sent.

## Seams

- `Execer`: a `pgxpool.Pool` in the server, a recorder in the unit tests. Real.

## Edges

Imports no Strait package. Imported by `cmd/strait`, `store`, `queue`, `workers`, and `testutil`.

## Data

None. It reads no table.

## How it works

1. A statement trigger finds work (`event_outbox` inserts; runs that become queued, or whose retry
   time is cleared; `webhook_deliveries` and `notification_deliveries` inserts that are due; `log_drain_feed` inserts; `timers`
   written due within two seconds; a scheduled run, a retry or a snooze given a time within two seconds) and raises a notice with SQLSTATE `SW001` naming the channel.
   The notice goes to the writing session only.
2. The notice handler records the channel on the connection.
3. The pool tracer sees each statement end. Once the connection is outside a transaction, a commit
   records the wake and a rollback or a failed commit drops it.
4. `Run` takes what is owed and sends one `pg_notify` per channel in one statement, at once when
   the node has been quiet and otherwise after a pause that starts at 5 ms and doubles to 40 ms while
   commits keep arriving.

5. A send that fails or takes longer than a second owes its channels again. `Run` repeats it after a
   pause that doubles from 50 ms to a second.

## Invariants and gotchas

- The sends use the dispatch pool. While every connection of it is busy a notification waits, up to a
  second, and is then repeated.
- The writing transaction never calls `pg_notify`. A transaction that notifies takes one
  database-wide lock and holds it until its commit is on disk, so with it every writer of events
  or runs commits one at a time.
- The owed set is taken before the statement runs. Clearing it afterwards would drop a commit made
  while the statement was returning ([specs/wake](../../specs/wake/README.md)).
- The notification commits with `synchronous_commit` off. It holds nothing to lose.
- The trigger functions set `client_min_messages = notice`, so a role or session that silences
  notices still reports.
- A savepoint that is rolled back can leave a wake owed. A needless wake costs a listener one
  empty look.
- A webhook delivery or a notification wakes only when it is inserted. A retry or a redelivery is
  picked up by the worker's poll.
- The PgQue ticker sends no notification (the vendored PgQue baseline, `000001`). In PostgreSQL a `NOTIFY` wakes
  every listening backend of the database whatever its channel, and each woken backend commits a
  transaction, so one notification costs a commit for every listener, none of them visible as a
  statement.
- The pause after a notification is `window` while commits keep arriving and widens by doubling to
  40 ms while they do, so a steady stream sends fewer notifications. A quiet spell sets it back to
  `window`, and the first commit after one still notifies at once.
- Metrics: `strait_wake_commits_total`, `strait_wake_notifications_total`,
  `strait_wake_notify_failures_total`.

## Testing

`wake_test.go` runs the coalescing in a `testing/synctest` bubble against a recording `Execer`.
`wake_integration_test.go` checks each kind of statement and every way a transaction can end
against PostgreSQL. `internal/crash/wake_test.go` measures the claim and dashboard latency of the
binary, with and without the wake. Scenario IDs are those of `EVT` and `DUR`.
`testutil.WakingPool` gives other packages a pool that wakes as the server's does.

## Changing it

A new channel that a trigger raises needs a bit and a name here, a trigger that raises it, and a listener that also
polls.
