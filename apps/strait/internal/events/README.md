# events

The transactional outbox and its relay. `events` owns how a committed change reaches everything
that reacts to it: live updates, webhook and notification deliveries, run audit entries, cache
invalidation, SLO wakes, the job health rollup, analytics export, and the audit log drain. `cmd/strait` runs the relay in
`worker` and `all` modes. Run events are written by the statements in `internal/store` and
`internal/queue` that change a run, workflow and cache events by database capture triggers, and Go
code that has an event of its own calls `Publish` in the transaction that makes the change.

## Interface

`Publish(ctx, tx, events...)` records events in `tx`. They commit and roll back with it, and
nothing is delivered before the commit. With no events it does nothing. Every event is checked
before any is written.

- `Event.ProjectID` is required. In a transaction scoped to a project it must be that project.
- `Event.Topic` is dotted lower case. `Event.AggregateType` and `Event.AggregateID` name what
  changed, and events of one aggregate are delivered in `seq` order.
- `Event.ID` is optional. Set a UUIDv7 to make a repeated publish do nothing.
- `Event.Payload` is marshaled to JSON and is at most `MaxPayloadBytes` (64 KB). It carries ids,
  states, and times, never a run's input or output, a secret, or a sealed value.

Typed errors: `ErrNoTransaction`, `ErrPayloadTooLarge`, `ErrInvalidEvent`, `ErrForeignProject`.

`NewRelay(Config)` returns a `Relay`. `Run(ctx)` publishes until `ctx` ends. `Drain(ctx)` takes
over from any running relay and publishes what is due, and `ExportPending(ctx)` takes over the same
way and exports one batch of analytics rows. `InvalidatedNamespaces()` lists which cache namespace each cache topic
invalidates.

The relay is the only publisher of a run's state and the only exporter of its analytics rows. It
publishes to two kinds of channel:

- `domain.RealtimeChannel(project, feed)`: the project's feeds, one envelope per event.
- `domain.RunStreamChannel(run)`: a `status_change` message per `run.state_changed`, with `from`,
  `to`, `seq`, and for `failed` the run's `error`. The SDK routes publish what a running run
  reports on the same channel; they publish no status.

Exported interfaces:

- `Store`: the outbox, delivery, and audit queries the relay uses. `InTx` is a savepoint when
  already in a transaction. Build it with `NewStore`, from queries that carry the audit signing
  key.
- `Listener`: `TryLead`, `Listen`, `TakeFence`, `Wait`, `Keepalive`, `Close`. One database session
  of its own.
- `Realtime`: `PublishBatch`.
- `CacheInvalidator`: `PublishInvalidate`.
- `BarrierWriter`: `WriteBarrier`. The relay calls it for a cache event before it marks the event
  delivered, so a revoked key or a removed permission is refused by the shared cache. A failed write
  keeps the event, with a backoff of at most 15 s, and is never given up on; one failure ends the
  pass's writes.
- `SLOWaker`: `Wake`. It must not block.
- `Analytics`: `Insert`, `Healthy`.
- `LogDrain`: `Enqueue` takes each new Record entry. It must not block.

`Store` and `Dial` are required; a nil sink is off. The listener must reach PostgreSQL directly:
behind a transaction-mode pooler, set `DATABASE_DIRECT_URL`.

## Hides

How the relay is elected and fenced, batch and retry behaviour, which topics reach which sink,
the outbox partitions and their retention, and the shape of the rows the sinks write, including how
a finished run's timeline is paged out to analytics.

## Seams

- `Store`: `NewStore` over `store.Queries`, and an in-memory store in unit tests. Real.
- `Listener`: `store.OutboxListener`. Hypothetical.
- `Realtime`: the Redis publisher and test recorders. Real.
- `CacheInvalidator`: the cache bus and test recorders. Real.
- `BarrierWriter`: `cache.BarrierWriter` and test recorders. Real.
- `SLOWaker`: the scheduler's SLO evaluator and test recorders. Real.
- `Analytics`: the ClickHouse exporter and test recorders. Real.
- `LogDrain`: the SIEM drain in `internal/logdrain` and test recorders. Real.

## Edges

Imports `store`, `domain`, `pubsub` (the message type), and `clickhouse` (the analytics row).
Imported by `cmd/strait`.

## Data

Owns `event_outbox` (partitioned by day on the time inside the UUIDv7 id, pages filled to 50
percent so the two marks of a row are written on its page; a mark can never be a HOT update, since
publication and export state are in index predicates), `event_outbox_relay`
(the fence), and `event_export_dead` (events whose analytics row ClickHouse refused).

Reads runs, their timelines (`run_events`) and costs (`billing_cost_events`), the errors of workflow
step runs, event waits (`event_triggers`), webhook subscriptions, notification channels, and which
projects have a log drain. Writes
`webhook_deliveries`, `notification_deliveries`, `job_run_stats` (finished runs per job, which
health scores, adaptive timeouts and SLOs read instead of `runs`), `log_drain_feed` (read by
`internal/logdrain`), and run entries in the Record (`record_entries`). Reads the Record
entries in the `seq` ranges that `record.appended` events name. The run entries the relay writes
itself carry no `record.appended` event (`AppendAuditEventsUnannounced`): an event only the relay
would read back costs an insert and a mark for nothing. The pass hands those entries to the log
drain after it commits, as it does the entries an event names.

### Topics

| Topic | Written by | Sinks |
|---|---|---|
| `run.created`, `run.state_changed`, `run.deleted` | the statement that changes `runs` | realtime, webhooks, notifications, run log drains, audit, job stats, SLO wake, analytics |
| `workflow_run.created`, `.state_changed`, `.deleted` | triggers on `workflow_runs` | realtime, webhooks, analytics |
| `workflow_step_run.created`, `.state_changed`, `.deleted` | triggers on `workflow_step_runs` | analytics |
| `event_trigger.created`, `.state_changed`, `.deleted` | triggers on `event_triggers` | realtime; on `.created` also the wait's notify URL (webhooks) and analytics; analytics when a wait is received or times out |
| `workflow_step_approval.created`, `.state_changed` | triggers on `workflow_step_approvals` | analytics |
| `project.created`, `.updated`, `.deleted`, `.revived`, `.suspended`, `.resumed`, `.settings_updated` | triggers on `projects` and `project_settings` | none |
| `environment.created`, `.updated`, `.archived`, `.unarchived`, `.deleted` | triggers on `environments` | none |
| `secret.created`, `.updated`, `.deleted` | triggers on `secrets` (environment variables included) | none |
| `connection.created`, `.updated`, `.expired`, `.revoked`, `.deleted` | triggers on `connections` | none |
| `member.added`, `.updated`, `.removed` | triggers on `project_member_roles` | none |
| `api_key.created`, `.rotated`, `.revoked` | triggers on `api_keys` | none |
| `role.created`, `.updated`, `.deleted` | triggers on `project_roles` | none |
| `cache.<aggregate>` | triggers on cached tables | cache invalidation |
| `record.appended` | every Record append except the relay's own, one event per chain (`first_seq`, `last_seq`) | log drain |
| `usage.limit_reached` | the admission that uses up a usage limit (`internal/store`) | none |
| `budget.breached` | the first decision or cost write that finds a cost budget breached in a period (`internal/store`) | none |
| `trigger.rejected` | event dispatch, for each matching subscription that started no run (aggregate: the stored event) | none |

## How it works

1. A change and its event commit together. After the commit the writing node notifies
   `strait_outbox`, at most once every few milliseconds ([wake](../wake/README.md)). The writing
   transaction sends nothing itself.
2. Each node dials a listener and tries the advisory lock. The one that gets it listens, raises
   the fence on that same session, and drains, running passes for as long as they find events.
   Then it pauses until `PassSpacing` (35 ms) has passed since the drain began, if that drain read
   events, and waits for a notification, at most the poll interval (250 ms). A notification can be
   lost, so the poll alone keeps write-to-dashboard under a second. The database ends a listener
   session that sends nothing for 30 s; a running relay sends at least every 5 s, between batches
   too.
3. A pass is one transaction: hold the fence and read up to 500 due events in `seq` order. It
   then plans every row in memory, from one read of the delivery targets of the batch's projects,
   one of the runs something is to be sent about, and one of the new event waits, and reads the
   announced Record entries.
   Under one savepoint it inserts the webhook deliveries in one statement, the notification
   deliveries in one, adds the finished runs to `job_run_stats` in one, writes the finished runs of
   projects with a log drain to their feed in one. It then settles the cache barriers, publishes
   live updates and invalidations, marks the events in one statement, and only then appends the
   audit entries in one batch, so that a chain's head is locked for that append and the commit
   alone. With an analytics store, the same statement also marks exported an
   event that the export would write no row for (`run.created`, a run that is not finished, and
   the like), so such an event is written once and not twice. The number of round trips does not
   grow with the batch, and an event that writes nothing costs none of its own.
4. An event that fails keeps `attempts`, `last_error`, and `next_attempt_at` (backoff from 1 s,
   doubling, at most 5 min). After 10 attempts it gets `failed_at` and is not tried again.
5. After the commit, jobs with a finished run are woken for an SLO evaluation, and the Record
   entries the pass announced, with those it appended itself, are queued on the log drain.
6. A separate loop on the leader exports finished runs, workflow runs, workflow steps, event
   waits as they are created, received and timed out, and approval requests and decisions to
   ClickHouse every 2 s. A finished run is one row with its queue wait, duration and costs, then its
   timeline. Timelines are read for the whole batch at once, 5,000 rows at a time, so reads do not
   grow with the number of runs. A run's event is marked once its last timeline row is in, so a pass
   that is given up keeps what it finished ([the model](../../specs/timeline-export/README.md)). The
   relay holds the fence while it reads and again while it marks, so a replaced relay marks nothing.
7. Hourly, the leader creates partitions 7 days ahead and drops those whose events were published
   more than 24 hours ago. A partition with a failed event is kept 14 days. Both go through
   database functions, because the server's role owns no table.

## Invariants and gotchas

- Delivery is at least once. Clients drop repeats by event id; delivery rows carry a dedupe key
  built from the event id.
- A live update carries `seq` and `aggregate_id`. Redis publishes are outside the pass's
  transaction, so a replaced relay can send an old batch after its successor moved on. A consumer
  ignores a `seq` lower than one it has seen for the same `table` and `aggregate_id`; the activity
  stream in `internal/api` does this per connection.
- A relay that dies loses the leader lock with its connection. One that stops running while its
  connection stays open (a frozen host, a network cut) loses it after 30 s, and the database ends
  a pass it left open after `DB_IDLE_IN_TRANSACTION_TIMEOUT`. The fence keeps it from writing
  when it runs again.
- The leader raises the fence through the listener session, never through the pool. A relay whose
  session is gone has lost the lock, and a raise made another way would fence off its successor.
- An event's analytics row comes from its payload and from reads made at export time. The pass
  that publishes an event marks it exported only when no row can come from it
  (`exportsNothing`, held to the export by `TestRelayMarksRowlessEventsExportedWhenPublished`), so
  a new analytics row for an existing topic needs that function to change with it
  ([the model](../../specs/outbox/README.md), `OutboxBrokenExportAtPublish.cfg`).
- The ClickHouse insert is outside any transaction. A relay replaced while it inserts leaves its
  rows there, and the successor inserts them again. A pass given up in the middle of a long
  timeline inserts that run's rows again too. A run that finishes a second time (a dead letter
  replayed in place) has its whole timeline exported again.
- The export reads no run event `data`, and a `message` only for an `error` event, which analytics
  groups failures by; the exporter reduces both to labels before it stores them.
- A run's cost is read when its row is built. The executor records it just after the run completes,
  so a row built in between has no compute cost.
- `strait_events_outbox_timeline_rows_total` counts timeline rows exported.
- A run's channel is named by the run alone. The message names the project of the event row, and
  the run stream in `internal/api` drops one that names another project.
- The relay writes rows and publishes to Redis and ClickHouse. It never calls a customer URL.
- The `job_run_stats` upsert adds to what a row holds, so only the transaction that marks the
  event may run it ([the model](../../specs/job-stats/README.md)). Health figures lag a finished
  run by one pass, and stop moving while the relay is behind. A run whose event is given up on is
  never counted. `strait_events_job_stats_runs_total` counts the runs added, and a failed add
  shows as `strait_events_outbox_sink_errors_total{sink="job stats"}`.
- When any of those writes fails, the pass rolls the savepoint back and writes the events one at
  a time, each under its own savepoint, so a delivery the database refuses or an entry the Record
  refuses holds back its own event and the later ones of its aggregate, and no other. That second
  try costs a few round trips per event and locks chain heads for the rest of the pass. The
  live updates of the failed try were already published, so the events that it delivered
  publish again with the second try; a consumer deduplicates on the event id.
- A result is read only for a run that a webhook subscription is told about.
- `log_drain_feed` is written only here. Passes run one at a time behind the fence, so its `seq`
  is in commit order, which the drain cursors rely on (`specs/logdrain`). An outbox `seq` is not.
- Delivery targets are read in every pass and not cached, so a subscription or channel that is
  removed or disabled gets nothing from a pass that starts afterwards. A target removed during a
  pass can fail that pass's insert, and the retry reads the targets again.
- Webhook, notification and audit payloads are encoded with their keys in alphabetical order. A
  receiver may hash the bytes, so a new field goes in its place in that order.
- The head lock no longer covers the Redis publish, which gives up after 2 s: the append is the
  last write of a pass. Measured at 300 runs a second, waits on `record_heads` longer than 2 ms fell
  from 299 and 1243 ms in all to 149 and 518 ms over the same window.
- With a log drain, one pass forwards at most a batch's worth of entries (500). A further
  `record.appended` event waits for the next pass, which follows at once. An event that names more
  than that on its own is forwarded whole.
- A leader's session runs passes while they read a whole batch or set some aside, and stops after
  the first pass that read less: what committed since sent a notification, which the session
  reads before it waits, so no pass is made only to find the end. `Drain` has no session and runs
  until a pass finds nothing.
- The pause keeps a busy relay from making a pass per wake. A run writes several events, each
  committed on its own, and a pass costs the fence read, the list read and the mark whatever it
  carries, so a pass per wake spent about 1.5 passes per run at 100 runs a second, and the pause brings that to about 0.5. With it,
  passes start at least `PassSpacing` apart and the events that commit meanwhile go in one
  batch. It is measured from the last drain that read events, so an event after an idle spell is
  published at once, and an empty drain woken by a stale notification does not begin a pause. It
  comes before the wait so the notifications that arrive during it are taken by that wait, with
  the pass that reads their events. A backlog is not paced: the passes inside one drain follow
  each other, and the pause holds no transaction, so the fence, the barrier and the keepalive are
  unaffected. The most it adds to a delivery is `PassSpacing`, which keeps p99 well under 50 ms at
  100 commits a second; a negative `PassSpacing` turns it off.
- Order holds per aggregate only: an event in backoff holds back later events of its aggregate.
- Order per aggregate also needs its producers to serialize. `seq` is taken at insert, not at
  commit, so every producer of one aggregate takes a common lock before it publishes and holds it
  until it commits (run producers write the run's `runs` row in the statement that inserts the
  event, and Record appends lock the chain's `record_heads` row). Otherwise a lower `seq` can
  commit after a higher one was delivered, and consumers ignore it.
- The scan is by `published_at IS NULL`, not a high-water mark, so a lower `seq` that commits
  late is still published. The scan does not use `SKIP LOCKED`; one relay reads at a time.
- The log drain gets an entry only after the pass commits, and only from the chain of the event's
  project. The drain buffers in memory, so a process that dies can lose what it queued.
- Redis publishes are best effort. A Redis outage must not hold back delivery rows, a client
  reads current state when it reconnects, and cached values expire. The one exception is the
  barrier of a cache event for a permission or an API key (`Config.Barrier`): its write is part of
  the delivery, because the entry it replaces is access that was taken away. The pass holds its
  transaction open while it writes barriers, so one failure ends the pass's barrier writes and
  so does `Config.BarrierPassBudget` (twice the 2s write timeout by default): the events behind a
  slow Redis wait for the next pass instead of holding the transaction for the sum of its answers.
- Sinks take the project from the event row, never from its payload. A run id does come out of
  the payload, so what is read about a run is used only when the run is in the event's project,
  and an id that is not a UUID is not looked up.
- The relay's queries take a `store.SystemScope`: a pass covers many projects, so each row
  carries its event's project. The ones for a single project's rows take its
  `store.ProjectScope`.
- `last_error` holds the sink and the kind of failure only. An error's text can repeat a payload,
  a secret, or a URL with credentials.
- A subscription gets one delivery per state change. A `dead_letter` run is sent as
  `run.failed`, and an `expired` one as `run.canceled`, to a subscription that names those.
- A workflow run's webhooks and analytics come from its events alone: whoever changes
  `workflow_runs`, the change is announced by the trigger in the same transaction, while the
  statement holds the row lock that keeps the run's events in order.
- A final workflow state is sent as `workflow.completed` or `workflow.failed`, so a run that fails
  and is then compensated is sent twice. Analytics has one row per workflow run, for the first
  final state it reaches (`from` is not `compensating`).
- A step has an analytics row only if it started. Its error is read when the row is exported, so a
  step that has run again since may report none.
- A wait's `notify_url` is read from `event_triggers` and is not in the event: live subscribers
  receive the payload. A wait with a notify URL gets one delivery, whoever created it. The relay
  skips a wait that already has one, which an instance of the release before this one writes.
- An approval or an event wait that a project purge removed before the export has no row.
- A wait's rows come from its events alone. A sleep that ends is also `received` in
  `event_triggers`, but gets no `received` row: no event arrived, and its length is not a latency.
  A timed out wait carries no time of its own, so its length runs to the change's transaction.
- The relay is the only writer of subscription deliveries, and each carries its event in
  `webhook_deliveries.event_id`. An executor of the release before this one still writes them in
  the transaction that moves the run, so the insert skips a subscription that already has a
  delivery of the same type from that transaction. Those carry no event id. A job's own callback
  URL is not a subscription: the executor writes it, with no event id either.
- Run statements and capture triggers write the outbox in the transaction that made the change,
  under that transaction's scope: a session with neither a project nor the platform scope cannot
  insert. The relay and the exporter work in platform-scope transactions, since a pass covers
  many projects.
- Alerts are on `strait_events_outbox_oldest_unpublished_seconds` (over 60) and
  `strait_events_outbox_failed` (over 0). Every node reports them, leader or not.

## Testing

Unit tests use an in-memory `Store` and recording sinks. `*_integration_test.go` runs the real
store against PostgreSQL and Redis, and `internal/crash/outbox_relay_test.go` (`-tags crash`)
kills, pauses, and cuts off relays of the real binary. `workflow_status_test.go` and
`outbox_waits_test.go` there kill every process as a workflow change, an approval decision, or a
new event wait commits. `cmd/strait` checks that every strong cache policy has a
capture trigger and an invalidation topic. Scenario ID prefix: `EVT`.

## Changing it

- A new topic needs its capture trigger or `Publish` call, its sink mapping, and the table above.
- A new sink needs a `Config` field, its wiring in `cmd/strait`, and a tenant test.
- A new cached table needs a trigger, an entry in the cache key map, and a strong cache policy.
- New event types for subscriptions go in `domain.SubscribableWebhookEventTypes` and
  `apps/docs/concepts/webhook-subscriptions.mdx`.
