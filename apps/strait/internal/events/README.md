# events

The transactional outbox and its relay. `events` owns how a committed change reaches everything
that reacts to it: live updates, webhook and notification deliveries, run audit entries (the
Record), cache invalidation, SLO wakes, the job health rollup, analytics export, and the audit log
drain. A change and its event commit in one transaction; the relay later turns the event into
effects, at least once, in order per aggregate. `cmd/strait` runs the relay in `engine` and `all`
modes. The events of a run, of every kind, are written by the statements in `internal/store` and
`internal/queue` that change it, pipeline step and cache events by database capture triggers, and Go code that has an event of its
own calls `Publish` in the transaction that makes the change.
The path from a change to each sink is in [events and sinks](../../docs/architecture/events-and-sinks.md).

## Interface

`Publish(ctx, tx, events...)` records events in `tx`. They commit and roll back with it and nothing
is delivered before the commit. Every event is checked before any is written.

- `Event.ProjectID` is required, and in a transaction scoped to a project it must be that project.
- `Event.Topic` is dotted lower case. `AggregateType` and `AggregateID` name what changed, and the
  events of one aggregate are delivered in `seq` order.
- `Event.ID` is optional; a UUIDv7 makes a repeated publish do nothing.
- `Event.Payload` is JSON of at most `MaxPayloadBytes` (64 KB). It carries ids, states and times,
  never a run's input or output, a secret, or a sealed value.
- An event has no version to set: the row takes the default of `event_outbox.version`, 1. See "A new payload shape" below.
- Typed errors: `ErrNoTransaction`, `ErrPayloadTooLarge`, `ErrInvalidEvent`, `ErrForeignProject`.

`Asked` is who asked for a run: the action, the actor, the address, the user agent, the request id, the trace and how the
request signed in. A trigger encodes it (`Asked.Encode`) and hands it to the store with the run, which saves it as
`asked` in the created event, in the statement that creates the run. The relay writes the trigger's entry from it. A trigger
that waits in a debounce window or a batch creates no run yet: the statement that buffers it saves `asked` in a
`job.trigger_buffered` event. The run that comes of it has no `asked`, so each trigger leaves one entry.

`NewRelay(Config)` returns a `Relay`, and `Run(ctx)` publishes until `ctx` ends. `Store` and `Dial`
are required and a nil sink is off. The listener must reach PostgreSQL directly, so behind a
transaction-mode pooler set `DATABASE_DIRECT_URL`.

`NewStore(queries)` is the `Store` of a server. What a webhook says of a run and the filter of a subscription come from
`RunFactQueries` (`ListRunFacts` and `ListSubscriptionFilters`), which it reads in the transaction of the pass.

The server calls nothing else. `Drain(ctx)` (publish what is due) and `ExportPending(ctx)` (export
one batch) take over from any running relay and work in the caller's goroutine; they exist so tests
and benchmarks, here and in other modules, can run the relay to a known point.

The relay is the only publisher of a run's state and the only exporter of its analytics rows. It
publishes to `domain.RealtimeChannel(project, feed)` (one envelope per event) and to
`domain.RunStreamChannel(run)` (a `status_change` per `run.state_changed`; the SDK routes publish what
a running run reports on the same channel, never a status).

Every webhook body, live update and log drain line names its event: `event_id` (the public `evt_` id), `seq` and
`version`. A live update also keeps `id`, the raw form it has always sent.

Sinks the relay calls, each an interface so tests record them: `Realtime.PublishBatch`,
`CacheInvalidator.PublishInvalidations`, `BarrierWriter.WriteBarrier`,
`ProjectClearer.ClearProject`, `SLOWaker.Wake`, `Analytics.Insert`, and
`LogDrain.Enqueue`. `SLOWaker` must not block, and `LogDrain` waits for room at
most a short, bounded time, since the relay delivers nothing meanwhile.

## Hides

How the relay is elected and fenced, batching and retry, which topics reach which sink, the outbox
partitions and their retention, and the shape of the rows the sinks write.

## Seams

- `Store`: `NewStore` over `store.Queries`, and an in-memory store in unit tests. Real.
- `Listener`: `store.OutboxListener`. Hypothetical.
- `Realtime` (the Redis publisher), `CacheInvalidator` (the cache bus), `BarrierWriter`
  (`cache.BarrierWriter`), `ProjectClearer` (`cache.ProjectEntries`), `SLOWaker` (the scheduler's
  SLO evaluator), `Analytics` (the ClickHouse exporter), `LogDrain` (`internal/logdrain`): each with test recorders. Real.

## Edges

Imports `store`, `domain`, `deadletter`, `pubsub` (the message type), `clickhouse` (the analytics row)
`crashpoint` and `telemetry`.
Imported by `rest`, `runs`, `cmd/strait` and the crash harness.

## Data

Owns `event_outbox` (partitioned by day on the time in the UUIDv7 id, pages filled to 50 percent so
the two marks of a row land on its page), `event_outbox_relay` (the fence), `event_sink_owed` (a published event
and a sink that has not taken its rows; ids only), `event_export_dead`
(events whose analytics row ClickHouse refused) and `event_export_batch` (one row: the batch the export has
open, or where its next one starts; ids only).

Reads runs, `run_events`, `billing_cost_events`, the environments and errors of step runs, `run_waits`, webhook
subscriptions, notification channels, which projects have a log drain, and the Record entries a
`record.appended` event names. Writes `webhook_deliveries`, `notification_deliveries`,
`run_stats` (finished runs per job, which health scores, adaptive timeouts and SLOs read instead
of `runs`), `log_drain_feed` (read by `internal/logdrain`) and run entries in the Record
(`record_entries`).

A live update names what changed in `table`: `runs` for a run of any kind, `waits` or `approvals`.

| Topic | Written by | Sinks |
|---|---|---|
| `run.created`, `.state_changed`, `.deleted` | the statement that changes `runs` | realtime, webhooks, notifications, run log drains, audit, job stats, SLO wake, analytics |
| `pipeline_run.*` | triggers on `runs` for kind `pipeline` | realtime, webhooks, analytics; on a `.created` that somebody asked for, audit |
| `pipeline_step_run.*` | triggers | analytics; on a `.state_changed` to completed, failed or skipped, notifications for a step whose `stage_notifications` asks (`stage_sinks.go`) |
| `approval.created`, `.state_changed`, `.escalated` | the statement of `internal/store` that writes the approval | realtime, on the feed of the waits; webhooks (`approval.requested`, `.escalated`, and the state it ended in); analytics for the approval of a pipeline step |
| `event_trigger.*` | triggers on `run_waits` | realtime; on `.created` the wait's notify URL (webhooks); analytics |
| `project.*`, `environment.*`, `secret.*`, `connection.*`, `member.*`, `api_key.*`, `role.*` | triggers on the table | none (the Record reads them elsewhere) |
| `cache.<aggregate>` | triggers on cached tables | cache invalidation |
| `record.appended` | every Record append except the relay's own, one event per chain | log drain |
| `slo.budget_warning` | `store.RecordSLOEvaluation`, with the evaluation | webhooks (`insight_sinks.go`) |
| `job.anomaly_detected` | `store.RecordJobAnomaly` | notifications, for the channels that hear of the job's environment (`insight_sinks.go`) |
| `usage.limit_reached`, `budget.breached` | `internal/store` | none |
| `bundle.applied` | the apply of a bundle in `internal/rest`, under the project's configuration lock | none |
| `workflow_run.version_held` (sent as `run.version_held`), `cleanup.failed` | the statement of `internal/store` in the transaction that pauses the run, or ends the cleanup run | realtime, webhooks, notifications (`version_held_sinks.go`, `cleanup_failed_sinks.go`) |
| `job.trigger_buffered` | `UpsertDebouncePending` and `InsertBatchBufferItem`, for a trigger that somebody asked for | audit (`trigger_buffered_sinks.go`) |
| `trigger.rejected` | `internal/triggers`, the scheduler (through `internal/runs`) and the stale buffer sweep | none |

## How it works

1. A change and its event commit together. After the commit the writing node notifies `strait_outbox`,
   at most once every few milliseconds ([wake](../wake/README.md)). The writing transaction sends
   nothing itself.
2. Each node dials a listener and tries the advisory lock. The node that gets it listens, raises the
   fence on that same session, and drains: it runs passes for as long as they read events. After a
   drain that read events it pauses until `PassSpacing` (35 ms) has passed since the drain began, then
   waits for a notification for at most the poll interval (250 ms). The poll alone keeps
   write-to-dashboard under a second when a notification is lost.
3. A pass is one transaction. In order, it holds the fence; reads up to `OUTBOX_RELAY_BATCH_SIZE` (500) due events in `seq` order;
   plans every row in memory from one read of the delivery targets, one of the runs something is to be
   sent about and one of the new event waits; reads the announced Record entries; settles the cache barriers; then, under one
   savepoint, writes the webhook deliveries, the notification deliveries, the `run_stats` upsert
   and the log drain feed, one statement per table; publishes the
   invalidations and the live updates, one Redis round trip each; marks the events; and appends the Record entries last, so
   a chain's head is locked only for that append and the commit. Writes whose answer nobody reads wait for the next
   statement that has one (`Store.KeepWrites`, `store.WithDeferringTx`), so a pass is about 8 round trips to PostgreSQL, or 11
   with webhooks, and they do not grow with the batch. The rows of the sinks before the Record are sent before the
   live updates: a relay killed while it writes them has announced nothing. The savepoint goes alone: the driver prepares every new statement of a
   round trip before it runs the first, so a locked table would fail it before there is a savepoint to go back to. With an analytics store, the same mark also sets exported on an event that would write no
   row; with none configured, on every event. `Config.ExportConfigured` without `Analytics` is a process that
   could not make its client: it marks nothing that has a row, so the events wait for one that can export.
4. After the commit, jobs with a finished run are woken for an SLO evaluation, and the Record entries
   the pass appended or announced are queued on the log drain.
5. A loop on the leader exports finished runs, pipeline runs, steps, event waits and approvals to
   ClickHouse every 2 s. A finished run is one row with its queue wait, duration and costs, then its
   timeline, read for the whole batch 5,000 rows at a time. Each batch is written down in `event_export_batch`
   under the fence, sent, and closed in the transaction that marks its events. Its id is the token of its
   inserts, one for each table, so whoever finds it open sends it again and ClickHouse drops what it has. A
   run's event is marked once its last timeline row is in ([the model](../../specs/timeline-export/README.md)).
6. Between passes the leader retries the sinks that are owed events (`owed.go`), one transaction for a batch of one
   sink: it plans the events again, writes the rows and clears their notes
   ([the model](../../specs/sinkowed/README.md)).
7. Hourly the leader creates partitions 7 days ahead and drops those whose events were published more
   than 24 hours ago (14 days when one has a failed event, and for as long as a sink is owed one). Both go through database functions,
   because the server's role owns no table.

A created event whose run somebody asked for leaves the entry of the trigger (`job.triggered`, `job.bulk_triggered`,
`pipeline.triggered`, `workflow.triggered`), about the job, pipeline or workflow, in place of the `run.created` entry of
`system:events`. Its id is the event's and it commits with the event's mark, so a trigger that commits leaves one entry
and a trigger that does not leaves none. A live update is sent without `asked`: only a reader of the Record sees an
address. An `asked` the relay cannot read leaves the plain `run.created` entry. A trigger that a job debounces or
batches creates no run, so its `trigger.buffered` event carries `asked` and leaves the entry `job.triggered` with
`change: buffered`. The run made from the buffer later has an entry of its own, of `system:events`.

The models are [outbox](../../specs/outbox/README.md), [sinkowed](../../specs/sinkowed/README.md), [job-stats](../../specs/job-stats/README.md),
[timeline-export](../../specs/timeline-export/README.md), [logdrain](../../specs/logdrain/README.md),
[wake](../../specs/wake/README.md) and [leader-failover](../../specs/leader-failover/README.md).

## Invariants and gotchas

- **At least once, in order per aggregate.** Clients drop repeats by event id; delivery rows carry a
  dedupe key built from it. An event in backoff holds back later events of its aggregate only.
- **An event is done for a sink only when its rows are saved.** The mark on the event and the note of what a sink
  missed commit together, and so do the late rows and the end of the note. `run_stats` has no key that would drop a
  second row, so nothing else keeps it right.
- **An event behind one that a sink is owed joins it** (`share`), so a sink gets the events of one object in order
  also when it is late. Passes and retries never run side by side.
- **Only a try with proof that the sink works counts toward the 10 attempts**: it took another row in the same
  transaction, or since the last try of this event. An outage thus gives up on nothing.
- **Order needs serialised producers.** `seq` is taken at insert, not at commit, so every producer of
  one aggregate takes a common lock before it publishes and holds it to commit: run statements write
  the `runs` row in the statement that inserts the event, and Record appends lock the chain's
  `record_heads` row. Otherwise a lower `seq` can commit after a higher one was delivered.
- **The scan is `published_at IS NULL`, not a high-water mark**, so a late lower `seq` still
  publishes. It does not use `SKIP LOCKED`; one relay reads at a time.
- **The fence is raised through the listener session**, never through the pool. A relay whose session
  is gone has lost the lock, and a raise made another way would fence off its successor.
- **A live update carries `seq` and `aggregate_id`.** Redis publishes are outside the pass's
  transaction, so a replaced relay can send an old batch late; a consumer ignores a `seq` lower than
  one it has seen for the same aggregate.
- **A live update carries public ids, a delivery row carries UUIDs.** Redis is the last stop of a live update, so it is
  changed here, all but the `project_id` of a run's status, which the stream compares. A webhook or a notification is
  changed by its sender.
- **What leaves says `status`, what is stored says `state`.** An event keeps the names of its columns (`state`, `from_state`,
  `undo_state`, the topic `run.state_changed`). A webhook and a live update say `status`, `from_status`, `undo_status` and
  `run.status_changed` (`statusFields`, `publicTopic`): `state` outside is only what a customer's code saved.
- **A live update of an approval says which one moved, and no more** (`approvalUpdateFields`): every stream of the project
  reads it, and who may see an approval is decided for each person.
- **`job_id` of a run event is the definition of the run**, of any kind. `kind` in the payload says which, and an event
  without it is taken for a job's.
- **Sinks take the project from the event row, never the payload.** A run id taken from a payload is
  used only when the run is in the event's project, and an id that is not a UUID is not looked up.
- **The relay never calls a customer URL.** It writes rows and publishes to Redis and ClickHouse.
- **Scope.** The relay's queries take a `store.SystemScope` (a pass spans projects); those for one
  project's rows take its `ProjectScope`. Producers write the outbox under their transaction's scope,
  and a session with neither a project nor the platform scope cannot insert.
- **What is exported is defined once**, in `exportRow` (`export.go`): the pass marks an event with no
  row exported and the export builds the row of every other. Add a new analytics row there and
  nowhere else (`TestRelayNeverMarksAnUnexportedRow` fails when a marked event has a row).
- **An export batch is sent whole until ClickHouse refuses it.** Only `clickhouse.ErrRefused` splits it into an
  insert per event, and the table is noted in `split_tables` first. After any other error the rows can be in, and
  other inserts would put them in twice. When every one of several events is refused nothing is marked and the
  batch stays open: that is a wrong table, not bad rows.
- **An insert starts and ends within `exportTimeout` (30 s) of the moment the fence was seen held**, by the wall clock
  too, since ClickHouse remembers a token for a bounded number of inserts. The windows in `internal/clickhouse` are
  sized for it: raise one with the other.
- **`run_stats` adds to what a row holds**, so only the transaction that marks the event may run
  it, or the one that clears its note. Health figures lag a finished run by one pass; a run whose event is given up on is never counted.
- **`log_drain_feed` is written only here**, and passes run one at a time behind the fence, so its
  `seq` is in commit order, which the drain cursors rely on. An outbox `seq` is not.
- **The keys of a payload come in one order**, because a receiver may hash the bytes, and fields are only
  added. The structs declare them in alphabetical order (webhook, notification, audit; a new field goes in its
  place) or in the order they came to be (live updates, wait notifications; a new field goes last). The bytes of a
  webhook are those of its `jsonb` column, which orders keys by length and then by bytes
  (`TestWebhookBodyNamesItsEvent` pins them). The signature covers the timestamp and those bytes.
- **A pass refuses a payload version above `maxEventVersion`** (`plan.go`). The event fails with the sink `event
  version`, is tried again like any other, and holds back its own aggregate.
- **A subscription gets one delivery per state change of a run, whatever its kind.** The type is `run.<status>`. A
  `dead_letter` run is sent as `run.failed` and an `expired` one as `run.canceled` to who names those, and `status` in the
  body has the real one. The end of an undo is an event of its own (`undo.completed`,
  `undo.failed`), from the topic `pipeline_run.undo_changed`.
- **The facts of a run are read, not carried.** Its kind, target, version and parent, and the filter of each subscription
  (`kinds`, `top_level_only`), come from `RunFactQueries` (`run_facts.go`), once per pass and only for runs that a
  subscription asked for by type. A filter narrows the `run.*` events alone. A run that is gone before the pass reads it
  passes no filter that asks for what is not known of it.
- **`last_error` holds the sink and the kind of failure only**; an error's text can repeat a payload,
  a secret, or a URL with credentials.
- **Redis is best effort**, except the barrier of a cache event for a permission or an API key
  (`Config.Barrier`): the entry it replaces is access that was taken away, so its write is part of the
  delivery. A failed barrier write keeps the event with a backoff of at most 15 s and ends the pass's
  barrier writes, as does `BarrierPassBudget` (twice the 2 s write timeout), so a slow Redis does not
  hold the transaction for the sum of its answers. The clearing of a project whose roles changed
  (`Config.Permissions`) is held to the same rules, and the API servers are then told that Redis is
  cleared, so none of them does it again.
- **A run's cost is read when its row is built.** The executor records it just after the run
  completes, so a row built in between has no compute cost.

### Failure modes and recovery

- **A relay dies.** It loses the leader lock with its connection. One that stops while its connection
  stays open (a frozen host, a network cut) is dropped by the lock session lease: the holder pings
  every 5 s and stops within 10 s, and the server frees the lock within 20 s. The fence keeps it from
  writing if it runs again, and the database ends a pass it left open after
  `DB_IDLE_IN_TRANSACTION_TIMEOUT`.
- **A pass of the backlog monitor or of the analytics export panics.** It is logged and the next pass
  runs. A panic of the publishing loop reaches the caller of `Run`, after both have stopped.
- **A sink refuses rows.** The pass rolls back the savepoint and writes each sink on its own (`deliverApart`),
  with a limit of 1 s for a lock and 5 s for a statement. The sinks that work get everything. The one that does not
  is tried one event at a time (`tryOut`), so one event it refuses holds back only its own aggregate in that sink.
  After 5 failures with nothing written, or one timeout, the sink is down: passes note its events and do not
  try it, and only the retries do, after 1 s, doubling to 5 s, or to 30 s when they time out. One event at fault, alone in a
  quiet sink, looks like an outage, so the events after it can be up to 5 s late there. The leader keeps this in memory (`sinkStates`), so a
  new leader finds out again with its first pass. The first pass that meets a locked table waits for the pool's
  `lock_timeout`, and then for 1 s more: the error of the write of all sinks does not say whose it is, so the sink is
  found by trying each.
- **A sink refuses one event for good.** After 10 counted tries its note gets `failed_at` and the later events of
  the object go on. It is kept 14 days and counted in `strait_events_outbox_failed`.
- **A late row is built from the targets of that moment.** A webhook or channel that was added while the sink was down gets the
  event, and one that was removed does not.
- **An event keeps failing as a whole**: a permission barrier that Redis refuses, a payload version this relay does not know, rows that
  cannot be built. It reaches no sink and holds back its aggregate. It keeps `attempts`, `last_error` and `next_attempt_at` (backoff from 1 s,
  doubling to 5 min). After 10 attempts (`deadletter.OutboxAttempts`) it gets `failed_at` and is not
  tried again.
- **ClickHouse is down, slow, or its answer is lost.** The batch stays open and the events unmarked, and the same
  batch is sent again after 2 s, then 4 s, doubling to 60 s. Nothing else waits for it. A relay that dies or is
  replaced leaves the batch to its successor. Each row lands once, also in the daily tables.
- **A run finishes a second time** (a dead letter replayed in place). That is another event, so the run gets a second
  row, its whole timeline is exported again, and the daily tables count it twice.
- **The log drain buffers in memory**, so a process that dies can lose what it queued.
- **Alerts:** `strait_events_outbox_oldest_unpublished_seconds` over 60 and `strait_events_outbox_failed`
  over 0, reported by every node, and `strait_events_outbox_oldest_unexported_seconds` over 900 (the export is
  behind) and over 21600 (retention has stopped). `strait_events_outbox_sink_oldest_owed_seconds{sink}` over 300: a
  sink does not take its rows. Whether the rows are then sent is watched by `strait_deliveries_oldest_due_seconds{sink}`,
  over 900, and `strait_deliveries_paused_seconds`, over 3600, from `cmd/strait`. Also `strait_events_outbox_sink_errors_total{sink}` and
  `strait_events_job_stats_runs_total`.

### Tuning

None of these is an environment variable except the first; the rest are `Config` fields with
defaults set in `relay.go`, and `cmd/strait` leaves them at the default.

| Knob | Default | Effect |
|---|---|---|
| `WEBHOOK_MAX_ATTEMPTS` | 3 | Attempts a webhook delivery row is given (`Config.WebhookMaxAttempts`). A job webhook gets the same from `store.Queries.SetWebhookMaxAttempts`. |
| `Config.PassSpacing` | 35 ms | Least time between starts of two busy passes; the most it adds to a delivery. Negative turns it off. |
| `Config.PollInterval` | 250 ms | How long an idle relay waits for a wake before it looks. |
| `OUTBOX_RELAY_BATCH_SIZE` | 500 | Events one pass reads (`Config.BatchSize`), 1 to 2000. More makes a backlog drain faster, and holds the heads of the chains and the rows of a batch in memory longer. |
| `Config.ExportInterval` | 2 s | Spacing of analytics inserts, doubled for each failure in a row after the first, to 60 s. |
| `Config.BarrierPassBudget` | 4 s | Time a pass may spend on cache barriers. |

The measured effect of the pass spacing and of appending the Record last is in the messages of the
`perf(events)` commits (`bf21716bd`, `92e486720`), and the capacity figures are in
[capacity](../../docs/perf/capacity.md); neither is copied here.

## Testing

Unit tests use an in-memory `Store` and recording sinks. `*_integration_test.go` runs the real store
against PostgreSQL and Redis. `internal/crash/outbox_relay_test.go` (`-tags crash`) kills, pauses and
cuts off relays of the real binary, `clickhouse_export_test.go` there kills them around an export, and `pipeline_status_test.go` and `outbox_waits_test.go` there
kill every process as a pipeline change, an approval decision or a new event wait commits. A unit
test here checks that every strong cache policy has a capture trigger and an invalidation topic. The
TLA+ models are listed above (`make specs`). Scenario ID prefix: `EVT`.

## Changing it

- A new topic needs its writing statement, capture trigger or `Publish` call, its sink mapping, and the table above.
- A new payload shape gets a new `version`. Ship the decoder and the raised `maxEventVersion` one release before
  any writer sets the version, because a relay of the release before can still lead. A field that is only added
  needs no new version.
- A new sink needs a `Config` field, its wiring in `cmd/strait`, and a tenant test. One with rows in PostgreSQL goes in
  `rowSinks` (`owed.go`), before the Record, and then fails on its own like the others. Its name is stored in
  `event_sink_owed`, so do not rename one.
- A new cached table needs a trigger, an entry in the cache key map, and a strong cache policy.
- New event types for subscriptions go in `domain.SubscribableWebhookEventTypes` and
  `apps/docs/concepts/webhook-subscriptions.mdx`.
- A change to what a sink is owed changes `specs/sinkowed`; one to the pass order changes `specs/outbox`; one to the export changes `specs/timeline-export`.

What not to do: do not send a request or call a customer URL from the relay; do not publish
from a goroutine outside the writing transaction; do not write `log_drain_feed`, `run_stats` or
Record entries from anywhere else; do not append to the Record before the last write of a pass; and
do not add a second delivery writer for a subscription, because each delivery carries its event id.
