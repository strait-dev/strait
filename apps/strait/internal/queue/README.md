# queue

The ready path of a run: inserting a run with its ready event, and claiming runs from PgQue. It
also owns enqueue backpressure (the per-project token bucket and the leases cut from it), the
parking of runs that cannot start, and the wake listener that tells an executor to look. PostgreSQL
holds the run; PgQue's ready-event log only says "this run, at this generation, is ready", and a claim moves the run to `running` in the same statement that reads it.
The API, the worker, the scheduler, the pipeline engine and `cmd/strait` call it.

## Interface

`NewPgQueQueue(db, runWriter, PgQueConfig)` returns the one `Queue`.

- **Enqueue:** `Enqueue`, `EnqueueInTx`, `EnqueueBatch`, `EnqueueBatchInTx`, `EnqueueExisting`. A queued
  run and its ready event commit together. `PgQueConfig.RunAdmission` counts and limits new runs inside
  that transaction, and `RunCounter` lets the insert of a single run count it itself.
- **Enqueue on a transaction that must not wait for the pool:** `EnqueueInTx`, or
  `EnqueueThrottledBatchInTx` under `DeferRouteSetup`. A route this process has not set up is an
  `UnpreparedRoutesError`: roll back, `PrepareRoutes`, and run the transaction again. The throttled
  batch takes the tokens of a batch from each project's bucket in one statement, so a batch the bucket
  cannot hold is refused whole with `ErrEnqueueThrottled` and admits none of its runs.
- **Create the runs of one request:** `CreateRunsInTx` is the run intake. It claims the keys, takes the
  tokens, inserts the runs, admits them and sends the ready events in round trips that grow with the projects
  and routes, not the runs. A run whose key is held is left out, and the answer names the run that holds it
  at its index. The `throttled` argument decides whether the runs spend enqueue tokens. `waiting` runs are
  stored without a ready event. The other batch methods claim and insert
  the same way, and a held key fails them.
- **Enqueue many accepted runs:** `EnqueueAcceptedBatchInTx` does what `EnqueueInTx` does for each run
  (key claim, backpressure, admission, ready event) in round trips that grow with the projects and
  routes, not the runs, and creates all of them or none. `CheckRunRoutes` asks the route question
  without writing.
- **Workflow runs:** `AnnounceWorkflowRunInTx` sends the ready event of a workflow run in the transaction
  that created it. The run goes to the route of the HTTP jobs and the claim takes it as it takes a job run,
  with its `Kind` set so the executor hands it to the workflow engine. A run of a workflow served by workers
  gets its event on the worker route of its workflow and queue, which `DequeueNForWorkerQueues` claims.
  `runDefinition` (`pgque_claim.go`) reads the limits of a run from its job or its workflow, so the
  `max_concurrency` and `max_concurrency_per_key` of a workflow park and release its runs on the path of a
  job's (`queue_release_parked` and `release_parked_on_slot_free` read both, migration
  `000113_worker_workflow_routes`). A workflow has no pause or disabled flag here. `WorkflowQueued` is the
  announcer the store gets for the runs a resume or a release of held runs queues: it sends under
  `DeferRouteSetup`, and the store rolls back, calls its `PrepareRoutes` and runs the transaction again.
- **Claim:** `Dequeue`, `DequeueN`, `DequeueNByProject`, `DequeueNForWorkerQueues`. A returned run is
  `running`, with an open attempt and a slot. `DequeueForWorkerSlots` takes no more runs of a worker queue than
  its workers have open slots, and sets `WorkerRoute` on each to say whose slot it goes to.
- **Admission before the transaction:** `AdmitEnqueue` (with `WithAdmittedEnqueue` on the context) takes
  a project's token in a statement of its own; `PrepareLeases` tops a lease up; `WithTxEnd` lets a
  caller report how its transaction ends so the lease is settled at that commit. `ReserveEnqueues` takes the
  tokens of many runs at once, and `EnqueueReservation.Release` gives back the ones no run used.
- **Loops the caller runs:** `Backpressure.RunRefills` (refills the leases ahead of the enqueues), `RunTicker` (ticks, redelivery of returned events, table rotation),
  `ActivateDueRuns` (due delayed runs, retries, snoozes, but none that a paused pipeline run holds), `ReconcileReadyRuns` (queued runs whose ready
  event is gone), `ReleaseParkedRuns` and `ReleaseGatedRuns` (parked runs that have room),
  `RequeuePausedJobRuns` (`RequeuePausedJobRunsInTx` on a transaction the caller holds),
  `HealthSampler.Run`, and the `QueueNotifier` that turns a wake into a poll.
- **Errors:** `ErrEnqueueThrottled` (`AsThrottled`), `ErrEnqueueTerminal` (`AsTerminalEnqueue`),
  `ErrCircuitOpen` (the `DBCircuit` a poller wraps its claim in).

The database handle of a consumer must send batches (`pgxpool.Pool` does): a claim is one batch. A tick
must run in another transaction than the send it should see.

## Hides

PgQue queue names and routes, batches and their acknowledgement, the ready-event payload, the claim
statement, and how a route is set up.

## Seams

- **Database** (`store.DBTX`): the pool, and mocks in unit tests. Real.
- **Run admission** (`RunAdmission`, `RunCounter`): `UsageRunAdmission` with `UsageRunCounter`, and none.
  Real.

## Edges

Imports `store`, `domain`, `dbscan`, `usage`, `wake` and `crashpoint`. Imported by `rest`, `worker`,
`scheduler`, `pipelines`, `telemetry`, `testutil` and `cmd/strait`.

## Data

Writes `runs`, `run_attempts`, `run_slots`, `run_parked`, `strait_pgque_ready_events`,
`strait_pgque_routes` and `project_rate_limits`, and reads `jobs`,
`projects`, `cost_budgets` and the endpoint circuit and health tables. The `pgque` schema is the
vendored SQL installed by migration `000001_extensions_pgque`; Strait's own functions over it (`pgque.nack_many`, `queue_receive`,
`queue_release_parked`, `queue_force_tick`, `queue_purge_dead_letter`) are at the end of that file and in
`000025`, `000028` and `000061`. A later file can replace a function of an earlier one, so read the last.

## How it works

1. **Enqueue.** The insert creates the run and sends one `run.ready` event naming the run and its ready
   generation to the queue of its route (HTTP, or one per worker queue). One statement
   inserts, sends the event, marks it and counts the run (`store.RunWrite`). The insert decides the route, so the
   queue expects one from the job as the maker of the run read it (`expectedRouteKey`), and the statement sends the
   event only when the stored run is on that route. That statement can be the whole
   transaction: of an enqueue that holds none, and of an API request that says the run is the last thing it writes
   (`WithFinalEnqueue`, `store.CommitWith`), so a trigger with no key and no counted limit is one round trip. A
   statement that could not do everything (a canary sent the run to another queue) stores nothing, and a
   transaction does it in steps: it sends the event after the insert, on the route the run got.
2. **Tick.** A tick turns the events committed since the last tick into one batch. `RunTicker` runs on
   one engine at a time, the holder of the `queue_ticker` lock (`cmd/strait/ticker.go`), and ticks
   every `QUEUE_PGQUE_TICK_INTERVAL` (50 ms) while its runs make ticks and backs off to
   `QUEUE_PGQUE_TICK_IDLE_INTERVAL` (1 s) when they do not. The ticker sends no notification
   (the vendored PgQue baseline, `000001`): nothing listens on `pgque_<queue>`, and a notification wakes every
   listening backend of the database. A claim also forces a tick so that what committed is
   visible: at most one per `ForcedTickGap` (10 ms) for a route, and a claim that comes sooner waits out
   the rest of the gap instead of skipping the tick. It forces none when ticks are still unread, when
   another claim's tick began after it did, or when it already holds runs. So no claim waits for the
   ticker, and a gap between two leaders hides no committed event ([specs/tickerleader](../../specs/tickerleader/README.md)).
3. **Wake and poll gap.** A claim pays the same fixed statements for one run as for a hundred, so the
   executor polls on a wake at most once per `QUEUE_WAKE_POLL_GAP` (40 ms; the first wake after a quiet
   spell polls at once), and the wakes between polls become one poll. The gap doubles up to
   `QUEUE_WAKE_POLL_GAP_MAX` while polls claim many runs and halves back as they claim few; the ceiling
   defaults to the base, so by default it does not grow. A poll claims at most the pool's free slots, so a
   wide ceiling lets a backlog feed itself when the gap exceeds slots over the arrival rate. The loop is
   in `internal/worker` (`nextWakePollGap`). A claim that ends with runs in hand before it read a tick begun after it
   did says so once through `TakeUnseen`, because the wake of an event committed by then is spent.
4. **Claim.** PgQue gives a consumer one batch at a time, so the claims of a process share it
   (`pgque_batch.go`): each takes a slice of as many events as it has room for, several run at once, and
   no event is in two slices. When the batch has more events than a claim asked for, one query puts them
   in claim order: the projects take turns (`takeTurns`), and the runs of one project go by their current
   priority, then age; the order is read again after 5 s. A slice is
   claimed in one round trip, which costs what the slice holds and not the batch: the claim moves a
   run to `running` only while it is queued at the generation its event names. It also says whether any
   cost budget covers the run's project or organization (`JobRun.NoCostBudget`), so budget admission
   reads nothing for a run that has none.
   The claim statement writes only what a move from queued into running can have (`store.RunClaimEffects`:
   timeline, outbox, slot and attempt), not the child, slot release, wait, chain and step effects of a general
   move, because each CTE costs the statement its table's setup and triggers even when it writes nothing.
5. **Look ahead.** The HTTP jobs of every project share one route, and the batch after this one is out of
   reach until this one is acked. So while a batch has more events than a claim asked for, a claim reads a few
   queued runs of the projects the batch has nothing of from `runs` (`lookAhead` in `pgque_turns.go`) and they
   take the next turn. Their events stay in the log and are dropped as stale when they are read. One claim at a
   time looks, 10 ms after the batch came, then every 10 ms while looks find runs and up to every 40 ms while
   they do not, and never more often than a tenth of the time. A look costs what the jobs with unfinished runs
   cost, not what their backlogs do. A claim for one project (`DequeueNByProject`) does not look. Model:
   `specs/projectturns`.
6. **Park.** When a run of a limited, paused or disabled job stays queued, a second round trip parks the
   runs the job has no room for, and their events are done with. A claim that leaves no such run skips it.
7. **Acknowledge or return.** When a slice yields at least one claim, the events of the other runs still
   queued go back to the batch for another claim. When it yields none they are all returned for redelivery
   after `NackDelay` (1 s), with two exceptions that keep the events in the batch. One is a claim whose
   runs were gone: another process reads the same batch and won them, so the claim tries the next slice.
   The other is an event of a project in `PgQueConfig.Partitions`, which waits for the claim of that
   partition. When its claim fails, its events go back to their place in the order. The batch
   is acknowledged when no event is left and no slice is out, so after every claim and parking committed,
   in whatever order they end. A claim that finds only slices others hold waits up to 100 ms for them,
   because its own event may be in the next batch; one that already holds runs returns at once.

### Admission leases

Backpressure is a token bucket per project in `project_rate_limits`. Taking a token from the row locks
the row until the transaction ends, so a hot project's triggers would run one at a time. Tokens are
therefore leased to the process in slices of `BACKPRESSURE_LOCAL_LEASE_SIZE` (32), and a rate limit
never admits more than the bucket kept:

- The process-local lease is credited only after the transaction that took it commits. `Enqueue`
  (`PostgresRunWriter`, `PgQueQueue`) owns its transaction and settles the lease at the commit
  (`TryConsumeInManagedTx`); a refused enqueue settles at once with nothing credited. It tops an empty lease
  up before it begins (`PrepareLease`), so the transaction as a rule finds its token in memory.
- While `RunRefills` runs, an enqueue that leaves the lease at its low-water mark (half a lease) asks for the
  next one and goes on, so an enqueue waits for the bucket only when the project spends half a lease faster than one refill takes. A background
  refill takes a whole lease or nothing, and a project it got nothing for has no further one until an enqueue
  of its own is given a lease: a throttled project costs no extra statements. The low-water mark is lower when
  the process would hold more than `maxPreparedLease` with the refill.
- A bulk trigger reserves one token for each item before its transaction (`ReserveEnqueues`). A bucket that
  cannot give them all reserves nothing and refuses nothing: the batch may create fewer runs, and asks for
  those in its transaction. The tokens of a batch that rolled back, and those no run used, go back to the
  bucket row, which never holds more than its maximum. After a commit whose outcome is unknown the spent ones
  are lost.
- A transaction the caller owns (`EnqueueInTx`, `TryConsumeInTx`, `TryConsumeNInTx`) spends a lease that is
  there and otherwise takes exactly one token, never filling the lease, because its rollback would return
  the tokens to the bucket while the lease kept them. A caller that reports how its transaction ends
  (`WithTxEnd`, which the API's request transaction does) has its enqueue fill the lease at that commit:
  one upsert of the bucket row per lease, not per run. The transaction's lease is its own: its first
  enqueue takes a lease from the row, later enqueues spend it, and the unspent tokens reach the process
  lease at the commit (a rollback returns them and credits nothing).
- A request that triggers one run takes its token before it begins its transaction (`AdmitEnqueue`, then
  `WithAdmittedEnqueue`). The take is a statement of its own on the pool that spends a lease token when
  the process has one, so the bucket row is locked for that statement only and the request holds one
  connection at a time. The enqueue spends the advance token first (`spendAdmitted`). A token the request
  does not spend is not returned: admission is stricter, never looser.
- A transition that creates many runs tops the lease up before it begins (`PrepareLeases`,
  `PrepareLeasesFor`, `Backpressure.PrepareLease`): when the process lease of a project holds fewer tokens
  than wanted, one statement on the pool takes the shortfall, at least a whole lease, and credits it to
  memory. A group of step ends (the handoff group of `internal/pipelines`) wants 8 plus 2 per end after the
  first, because it enqueues the runs that follow all of its ends in one batch and a batch is admitted from
  the lease only when the lease holds all of it. What a process holds ahead of its transactions is bounded by
  an eighth of the bucket and 128 tokens (`maxPreparedLease`): idle lease tokens are out of the bucket and no
  other process can spend them. It is best effort, and the enqueue that needs a token asks the bucket itself
  and is throttled there. Measured on the diamond pipeline at 50 to 75 a second, this took the batch
  takes inside a transaction (up to 84 tokens, which locked the row until the commit) from 75 of 363 bucket
  statements to none.
- The runs a transition creates together (`EnqueueThrottledBatchInTx`, `EnqueueAcceptedBatchInTx`) are
  admitted by `consumeForRuns`: from the tokens the transaction's own refill left, then from the process
  lease when it holds all of the batch, and only then from the bucket row. A batch is never split between
  lease and row, and a batch the bucket cannot hold is refused whole. A caller that wants what the bucket
  does hold retries on smaller batches; the event send in `internal/pipelines` halves its batch until it
  fits.
- A lease refill that its leader's context cancels is retried by a waiter whose own context is alive; only
  a throttle falls back from a lease to a single token.
- `project_rate_limits` has no index on `updated_at`, and its pages are filled to 50 percent: a take
  rewrites one row, and an index on any column it sets would make every take write a new entry.
  `LowestAvailableTokens` scans the rows once per sample instead, and returns the lowest balance with the
  refill each bucket has earned.

### Parked runs

`run_parked` (migration `000025_parked_runs`) holds runs a job has no room for. `queue_release_parked`
is called by a trigger on `run_slots` (a slot was freed) and one on `jobs` (resumed, enabled, or a limit
raised or removed), so it runs in the transaction that made the room, and by `ReleaseParkedRuns` as the
safety net. A run its endpoint's gate refused is parked with `run_parked.gate` set (migration
`000028_gated_runs`, `pgque_gate.go`); `ParkBehindGate` moves it to `queued` and parks it in one
transaction, freed slots do not release it, and `ReleaseGatedRuns` releases one probe or clears the gate.
A release reads the first 1,000 parked runs of the job and the next ones of the freed keys. When those 1,000 do
not fill the room, the same statement steps through every key that waits, one index read for each, and takes the
next runs of those with room (migration `000126_release_parked_per_key`). It does so under the job's park lock, so
its cost grows with the number of waiting keys and not with the backlog.
Models: `specs/returnbatch`, `specs/parked-keys`, `specs/gatepark`, and the rules in `docs/architecture/run-lifecycle.md`.

## Invariants and gotchas

- **Enqueue joins the caller's transaction.** `Enqueue` and `EnqueueBatch` store the runs in the
  transaction on the context when there is one, inside a savepoint that a refusal rolls back, and in a
  transaction of their own otherwise. A second transaction would hold another pool connection while the
  first waits for it, and a pool full of requests in that state serves none (`TestTriggerHoldsOneConnection`).
- **The database clock decides due.** A run created with no state is queued or scheduled by the database
  clock in the insert. The process's guess (`normalizePgQueEnqueueStatus`) only decides whether to set a
  route up first, and the ready event is sent for the runs the insert left `queued`.
- **A priority orders the runs of one project.** It does not put a run before those of another project: the
  first run of each project goes before the second of any (`takeTurns`).
- **A run found ahead of its event is not an event of the batch.** It is never returned to PgQue and never
  keeps the batch open (`withoutEarly`, `pgQueActiveBatch.Early`). Anything added to the batch must keep that.
- **A stale event is dropped.** An event whose run left the generation it names is dropped with its batch.
- **Route setup waits on nobody.** The first run of a route sets it up on a pool connection of its own,
  once per process. Inside a transaction set it up before the transaction begins (`PrepareRouteForJob`,
  which reads nothing, so the job it is given must carry its `EnvironmentID`). A caller holding a
  transaction waits at most `routeTxWait` (1 s), then gets an `UnpreparedRoutesError`. Several processes
  set up the same route at the first trigger, so every step of `ensureRoute` must succeed when another got
  there first, and a consumer name is unique across queues, so registration locks the consumer name.
  Model: `specs/route-setup`, `specs/queueroute`.
- **Dead letter events.** A returned event delivered more often than the queue allows (5 retries,
  `queue_max_retries` default) goes to `pgque.dead_letter`; `ReconcileReadyRuns` sends a new event once the
  run's ready marker is stale (`ReadyEmitStaleAfter`, 20 s), and leaves parked runs alone. `sweep_engine`
  deletes dead letter events after 7 days, `queue_purge_dead_letter` never deletes a younger one, and the
  app role may not call PgQue's replay or unsubscribe functions, which delete them too.
- **Two locks per job.** The claim's job lock serialises counting slots, and the park lock
  (`queue_park_lock_key`) orders parking against releasing. A release takes only the park lock, because the
  transaction it runs in may already hold run rows a claim waits for. Park locks are taken in job id order
  only; one that frees slots of several jobs takes a lower job's lock if it is free and otherwise skips
  that release, which `ReleaseParkedRuns` then makes (`specs/parkorder`). Any other order brings the
  deadlock back. Advisory locks of limited jobs are taken in a statement before the claim, so the claim
  counts slots committed by whoever held the lock.
- **`queue_release_parked` repeats the claim's rules** for whether a run can start. Change both.
- **No database call or wait holds a route's `mu`.** It guards the hand-out of slices in memory. One
  claim at a time receives (`receiving`, a channel a canceled claim can leave) or reads the claim order
  (`ordering`), and the others go on with what the batch has.
- **Return events with `pgque.nack_many`**, never `pgque.nack`: it reads the whole batch twice per event.
- **Receive with `queue_receive`**, never `pgque.receive`. Every process receives under one consumer name,
  and PgQue's own locking raises `does not see tick <NULL>` when another process moves the cursor meanwhile
  (`specs/sharedconsumer`).
- **A claim never relies on the ticker.** It runs on one engine, so nobody ticks for about a second after that
  engine dies, and for up to 21 s when its network goes silent. Returned events wait that long for their
  redelivery. `HealthSampler` reports the time since the last tick as `strait_queue_pgque_tick_lag_seconds`:
  an idle queue is ticked once a minute, and `StraitQueueTickLagHigh` fires past two minutes.
- **A forced tick is one statement.** `queue_force_tick` (migration 000061) runs PgQue's forced tick
  and the ticker together with its caller's rights, so the application role needs no new grant.
- **The lag read after a full batch is throttled.** It feeds only a gauge, so it runs at most once a
  second (`pgQueLagProbeInterval`). The read after an empty batch decides whether to receive again and
  is never skipped.
- **The receive and the lag read are one batch, the tick before them is not.** `receiveWithLag` sends
  both in one round trip and one transaction, so a claim that finds nothing costs one commit and not
  two. The forced tick stays a transaction of its own and commits before the receive starts, because
  the receive must see it (`TestSendTickAndReadAreSeparateTransactions`).
- **The tick, the ack and an empty receive do not wait for the disk.** They commit with `synchronous_commit` off
  (`pgQueAsyncCommit`), so a claim waits for two flushes and not four, and one that finds nothing for none. A crash of
  the database can take back the last of them, and nothing is lost: the events are handed out again and the claim statement drops
  those whose run moved. The claim, the parking, the nack and the receive that hands out a batch stay durable. The last one
  because batch ids come from a sequence: after a crash the same id could name another batch, and a late ack would
  close it unread. Tests: `TestClaimSurvivesALostAck`, `TestClaimCommitsThatWaitForTheDisk`; model:
  [specs/claim](../../specs/claim/README.md).
- **The ticker sends no notification** (the vendored PgQue baseline, 000001). Nothing listens on `pgque_<queue>`, and a
  notification wakes every listening backend of the database. Do not restore it.
- **The ready-event payload is read and written by hand** (`marshalPgQueReadyEventText`,
  `decodePgQueReadyEvent`): flat JSON of strings and integers. A new member of another kind needs the
  reader changed first, in a release before the writer.
- **The wake listener pings its connection** after 15 s of silence and gives it up when the ping fails or
  takes over 5 s, because a peer that vanished without a reset leaves the read blocked for hours. Every
  LISTEN, the first included, is followed by one wake, so readers look once for anything missed while no
  connection listened.
- **A single statement commits by itself**, so it must not create a run that is left uncounted or without
  its event: it divides by the number of rows each write returned, and the error rolls it back
  (`store.ErrRunWriteMissed`); the enqueue then takes a transaction. It needs a backpressure token the
  process already holds, so about one enqueue in `LocalLeaseSize` takes a transaction to refill. A run
  with a key, an exact usage check, a worker route this process has not set up, or a time ahead of the process
  clock takes a transaction too. The last is because the database clock decides its state. Every run of a job
  whose canary sends it to another queue pays for one statement that stores nothing before its transaction.
- **Cost of a claim.** `Enqueue` of a run with no key is one round trip (four with a key: begin, key,
  run, commit); a claim is one round trip plus reading and acknowledging the batch; returning a batch that
  yields no claim is one however many events it holds; releasing parked runs costs none, because it runs
  inside the statement that makes the room. The benchmarks report `rt/op`.

### Failure modes and recovery

- A claim cut mid-statement can commit without its reply being read; the worker gives a claim a grace
  period after shutdown (`claimShutdownGrace`, 5 s) for this reason, and the run is recovered by its lease
  if the executor still dies.
- A ready event lost or dead-lettered leaves a `queued` run with no event: `ReconcileReadyRuns` repairs it.
- A returned event that cannot be returned counts in
  `strait_queue_pgque_background_errors_total{operation="nack"}` (`"park"` for a failed park); the claim
  stands and the runs are returned like any other.
- A database that stops answering opens the `DBCircuit` the executor wraps its claim in, so a poll skips
  until a half-open probe succeeds. The wait between probes doubles from 2 s to at most 15 s, which bounds how
  long a poller stays idle after the database is back.
- `strait_queue_oldest_queued_age_seconds` and `strait_queue_lag_seconds` count from when a run became ready:
  queued, due after its delay, or given room at its job's limit. The first is the longest wait now, sampled;
  the second is the wait of each claimed run. Runs that wait on purpose are in neither.
- Metrics to watch: `strait_queue_runs_parked_total` and `strait_queue_parked_runs` by `reason`,
  `strait_queue_parked_swept_total` (a steady rate means releases are being missed),
  `strait_queue_pgque_returned_events_total` by `reason` (`not_claimable`, `invalid`; any `invalid` is a
  payload this binary cannot read), `strait_queue_notify_ping_failures_total`,
  `strait_queue_notify_catchup_wakes_total`, and `strait_queue_health_sample_failures_total` by
  `sample` and `stage` (a non-zero rate means the gauges may hold their last value).

### Tuning

| Variable | Default | Effect |
|---|---|---|
| `QUEUE_PGQUE_TICK_INTERVAL` | 50 ms | How often the one ticker of a deployment closes a batch while events arrive. |
| `QUEUE_PGQUE_TICK_IDLE_INTERVAL` | 1 s | Longest wait between ticker runs when they make no tick; it doubles from the tick interval and resets after a tick. |
| `QUEUE_WAKE_POLL_GAP` | 40 ms | Least time between two polls a wake causes. |
| `QUEUE_WAKE_POLL_GAP_MAX` | 40 ms | How wide the gap may grow while polls claim many runs. |
| `QUEUE_PGQUE_MAINTENANCE_INTERVAL` | 30 s | PgQue maintenance, run from Strait's ticker. |
| `QUEUE_PGQUE_ROTATION_PERIOD` | 5 m | Event-table rotation; shorter reclaims acknowledged rows sooner. |
| `BACKPRESSURE_ENABLED` | true | The per-project enqueue bucket. |
| `BACKPRESSURE_DEFAULT_MAX_TOKENS` | 1000 | Burst capacity of a project with no row of its own. |
| `BACKPRESSURE_DEFAULT_REFILL_PER_SEC` | 500 | Refill rate of such a project. |
| `BACKPRESSURE_LOCAL_LEASE_SIZE` | 32 | Tokens leased to a process; `1` is strict per-trigger accounting. |
| `MAX_DEQUEUE_BATCH_SIZE` | 100 | Runs one worker polls at once. |

`ForcedTickGap`, `NackDelay` and `ReceiveWindow` are `PgQueConfig` fields with defaults of 10 ms, 1 s and
100, not environment variables. Measured effects of these settings are in
[capacity](../../docs/perf/capacity.md) and [pipeline-handoff](../../docs/perf/pipeline-handoff.md); do
not copy them here.

## Testing

Unit tests drive the dequeue through a mock `store.DBTX`; `-tags integration` runs against Postgres
(claims, parking, gates, leases, route races, the wake listener), and `internal/crash` kills real
processes around claims (`TestStepHandoffLatency`, with a poll of 20 s, holds the forced tick wait).
Models: `specs/claim` (claim, acknowledgement, retry release), `specs/returnbatch` (parking, release and
returning the rest of a batch, with a lost return and a crash), `specs/queueroute`, `specs/route-setup`,
`specs/parkorder`, `specs/gatepark`, `specs/sharedconsumer`, `specs/tickerleader`, `specs/projectturns`,
`specs/rowclaim`, `specs/wake`. `TestP0NoisyNeighbor` in `test/loadtest` measures what a project's backlog costs the others.
Benchmarks:
`BenchmarkDecodePgQueReadyEvent`, `BenchmarkLimitBoundCycle` and `BenchmarkTriggerOneProject`.
Scenario ID prefix: `RUNS`.

## Changing it

A change to the claim or the acknowledgement changes `specs/claim`; one to the order of a batch or the look
ahead changes `specs/projectturns`; one to parking or releasing changes
`specs/returnbatch`; one to route setup changes `specs/queueroute` and `specs/route-setup`. A change to
the payload keeps the old form readable while events written by the previous release can still be
delivered. A new setting goes through `internal/config`, `.env.example` and the env page in `apps/docs`.

What not to do: do not use `FOR UPDATE SKIP LOCKED` (`internal/skiplocklint` fails the test run); do not
write a run's queued state without its ready event in the same transaction; do not take a bucket row
inside a transaction that stays open, take the lease before it begins; do not open a second connection
from inside a transaction; and do not claim with a bare `pgque.receive`.
