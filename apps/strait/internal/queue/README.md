# queue

The ready path of a run: inserting a run with its ready event, and claiming runs from PgQue.
It also holds the enqueue outbox writer, enqueue backpressure, and the queue wake listener.
The API, the worker, the scheduler, the workflow engine, and `cmd/strait` call it.

## Interface

`NewPgQueQueue(db, runWriter, PgQueConfig)` returns the one `Queue`.

- Enqueue: `Enqueue`, `EnqueueInTx`, `EnqueueBatch`, `EnqueueBatchInTx`, `EnqueueExisting`.
  A queued run and its ready event commit together. `PgQueConfig.RunAdmission` counts and
  limits new runs inside that transaction, and `RunCounter` lets the insert of a single run
  count it itself.
- Enqueue on a transaction that must not wait for the pool: `EnqueueInTx` or
  `EnqueueThrottledBatchInTx` under `DeferRouteSetup`. A route this process has not set up is an
  `UnpreparedRoutesError`: roll back, `PrepareRoutes`, and run the transaction again.
  `EnqueueThrottledBatchInTx` takes the tokens of a batch from each project's bucket in one
  statement, so a batch the bucket cannot hold is refused whole with `ErrEnqueueThrottled` and
  admits none of its runs. A caller that wants what the bucket does hold enqueues smaller batches.
- Enqueue many accepted runs: `EnqueueAcceptedBatchInTx` does what `EnqueueInTx` does for each
  run (key claim, backpressure, admission, ready event) in round trips that do not grow with
  the runs, and creates all of them or none. It uses no connection but the caller's: a route
  not set up yet is an `UnpreparedRoutesError`, so roll back, `PrepareRoutes`, and start again.
  `CheckRunRoutes` asks the same question without writing.
- Claim: `Dequeue`, `DequeueN`, `DequeueNByProject`, `DequeueNForWorkerQueues`. A returned run
  is `running`, with an open attempt and a slot.
- Loops the caller runs: `RunTicker` (ticks, redelivery of returned events, table rotation),
  `ActivateDueRuns` (due delayed runs, retries, snoozes), `ReconcileReadyRuns` (queued runs
  whose ready event is gone), `ReleaseParkedRuns` (parked runs that have room),
  `RequeuePausedJobRuns`.
- Errors: `ErrEnqueueThrottled` (`AsThrottled`), `ErrEnqueueTerminal` (`AsTerminalEnqueue`),
  `ErrCircuitOpen`, `ErrOutboxJobNotFound`.

The database handle of a consumer must send batches (`pgxpool.Pool` does): a claim is one
batch. A tick must run in another transaction than the send it should see.

## Hides

PgQue queue names and routes, batches and their acknowledgement, the ready-event payload, and
the claim statement.

## Seams

- **Database** (`store.DBTX`): the pool, and mocks in unit tests. Real.
- **Run admission** (`RunAdmission`, `RunCounter`): `UsageRunAdmission` with
  `UsageRunCounter`, and none. Real.

## Edges

Imports `store`, `domain`, `dbscan`, `usage`, `crashpoint`. Imported by `api`, `worker`,
`scheduler`, `workflow`, `telemetry`, `testutil`, and `cmd/strait`.

## Data

Writes `runs`, `run_attempts`, `run_slots`, `run_parked`, `strait_pgque_ready_events`,
`strait_pgque_routes`, and `enqueue_outbox`, and reads `jobs`. The `pgque` schema is the
vendored SQL installed by migration `000001_extensions_pgque`. Strait's own functions over the
snapshot, `pgque.nack_many` among them, are at the end of that file.

## How it works

1. Enqueue inserts the run and sends one `run.ready` event naming the run and its ready
   generation to the queue of its route (HTTP, or one per worker queue). For an HTTP run the
   insert statement also sends the event, marks it and counts the run (`store.RunWrite`).
2. A tick turns the events committed since the last tick into one batch. Every claim pays the
   same fixed statements for one run as for a hundred, so the executor polls on a wake at most
   once per `QUEUE_WAKE_POLL_GAP` (40 ms; the first wake after a quiet spell polls at once), and
   the wakes between polls become one poll. The gap can double up to `QUEUE_WAKE_POLL_GAP_MAX`
   while polls claim many runs and halve back as they claim few. The ceiling defaults to the gap
   itself: a poll claims at most the pool's free slots, so a gap wider than slots over the arrival
   rate caps claims below the arrival rate and the backlog feeds itself (measured at 300 per
   second with 25 slots: start p99 of 37 s with a 250 ms ceiling, 1.5 to 3 s without).
3. A consumer reads the whole batch and claims from it with one round trip: the claim moves a
   run to `running` only while it is queued at the generation its event names. It also says
   whether any cost budget covers the run's project or organization (`JobRun.NoCostBudget`),
   so budget admission reads nothing for a run that has none.
4. When a run of a limited, paused or disabled job stays queued, a second round trip parks the
   ones the job has no room for. Their events are done with. A claim that leaves no such run
   skips it.
5. When a batch yields at least one claim, the events of the other runs still queued stay in
   the batch for the next call. When it yields none, they are all returned for redelivery after
   `NackDelay`.
6. A batch with nothing left is acknowledged, after the claim and any parking committed.
7. A claim that took every event of a batch smaller than `ReceiveWindow` returns at once. The
   next batch can only hold events that arrived after its tick, and each of those woke the
   executor on its own, so looking for it first would hold back the runs already claimed.

### Parked runs

Migration `000025_parked_runs` holds `run_parked` and the release. `queue_release_parked` is
called by a trigger on `run_slots` (a slot was freed) and one on `jobs` (resumed, enabled, or a
limit raised or removed), so it runs in the transaction that made the room, and by
`ReleaseParkedRuns` as the safety net. It sends the stored ready event to the queue it came
from. `specs/returnbatch` models it, and `docs/architecture/run-lifecycle.md` states the rules.

A run its endpoint's gate refused is parked too, with `run_parked.gate` set to the endpoint key
(migration `000028_gated_runs`, `pgque_gate.go`). `ParkBehindGate` moves the run to `queued` and
parks it in one transaction. Freed slots do not release a gated row; `ReleaseGatedRuns` releases
one probe, or clears `gate` and hands the rows to `queue_release_parked`. It reads
`endpoint_circuit_state` and `endpoint_health_scores`, which the executor writes. `specs/gatepark`
models it.

| Metric | Means |
|---|---|
| `strait_queue_runs_parked_total` | Runs parked, by `reason`: `limit` or `gate`. |
| `strait_queue_parked_runs` | Runs parked now, by `reason`. |
| `strait_queue_gate_released_total` | Runs that left a gate, by `kind`: `probe` or `open`. |
| `strait_queue_parked_swept_total` | Releases made by the safety net. A steady rate means releases are being missed. |

### Costs

| Operation | Database round trips |
|---|---|
| `Enqueue` of an HTTP run with no key | 1 |
| `Enqueue` with an idempotency key | 4: begin, key, run, commit |
| `EnqueueInTx` of an HTTP run | 1, plus 1 for a key |
| Claim from one batch | 1 for the claim, plus reading and acknowledging the batch |
| Return a batch that yields no claim | 1, however many events it holds |
| Park what a claim left blocked | 1, only when there is something to park |
| Release parked runs | none: it runs inside the statement that makes the room |
| Redeliver returned events | 1 for every 10 events |

`strait_queue_pgque_returned_events_total` counts returned events by `reason`
(`not_claimable`, `invalid`). Runs behind a limit are parked, not returned, so
`not_claimable` is runs not due or not for the caller; any `invalid` is a payload this binary
cannot read. A return that fails counts in
`strait_queue_pgque_background_errors_total{operation="nack"}` instead, and a park that fails
in `{operation="park"}`: the claim stands and the runs are returned like any other.

## Invariants and gotchas

- `Enqueue` and `EnqueueBatch` store the runs in the transaction on the context when there is
  one, as an API request has, inside a savepoint that a refusal rolls back, and in a transaction
  of their own otherwise. A second transaction would hold another pool connection while the first
  waits for it, and a pool full of requests in that state serves none of them. The run is then
  visible only when the caller commits. `TestTriggerHoldsOneConnection` and
  `TestPgQue_EnqueueUsesTheTransactionOnItsContext` hold it.
- A run created with no state is queued or scheduled by the database clock, in the insert. The
  guess an enqueue makes from its own clock (`normalizePgQueEnqueueStatus`) only decides whether
  to set a route up first; the ready event is sent for the runs the insert left `queued`
  (`run.Status` after it), so a process whose clock is off neither announces a scheduled run nor
  leaves a due one unannounced. `TestPgQueEnqueueFollowsTheDatabaseClock` holds it.
- An event whose run left the generation it names is stale and is dropped with the batch.
- The first run of a route sets the route up on a pool connection of its own, once per process.
  Inside a transaction, set it up before the transaction begins (`PrepareRouteForJob`):
  otherwise a pool full of such transactions waits on itself. A caller that holds a transaction
  (a `pgx.Tx` as `db`, or one on the context) waits at most `routeTxWait` for the route and the
  connection, then gets an `*UnpreparedRoutesError` instead of waiting on itself. Roll back,
  `PrepareRoutes`, and start again; `PrepareRouteForJob` reads nothing, so the job it is given must
  carry its `EnvironmentID`. Model: `specs/route-setup`.
- A returned event that has been delivered more often than the queue allows (5 retries) goes
  to `pgque.dead_letter`; `ReconcileReadyRuns` sends a new event once the run's ready marker
  is stale (`ReadyEmitStaleAfter`). It leaves parked runs alone. `sweep_engine` deletes dead
  letter events after 7 days. `queue_purge_dead_letter` never deletes a younger one, and the
  app role may not call PgQue's replay or unsubscribe functions, which delete them too.
- Two locks per job: the claim's job lock serializes counting slots, and the park lock
  (`queue_park_lock_key`) orders parking against releasing. A release takes only the park lock,
  because the transaction it runs in may already hold run rows a claim is waiting for.
- A transaction waits for park locks in job id order only. One that frees slots of several jobs
  in separate statements takes a lower job's lock if it is free and otherwise skips that release,
  which `ReleaseParkedRuns` then makes ([specs/parkorder](../../specs/parkorder/README.md)).
  Take park locks any other way and the deadlock returns.
- `queue_release_parked` repeats the claim's rules for whether a run can start. Change both.
- `pgque.nack` reads its whole batch twice per event, so return events with
  `pgque.nack_many`, never one at a time.
- Every process receives under one consumer name, so receive with `queue_receive`, never
  `pgque.receive`: PgQue's own locking raises `does not see tick <NULL>` when another process
  moves the cursor meanwhile (`specs/sharedconsumer`).
- The ready-event payload is written and read by hand (`marshalPgQueReadyEventText`,
  `decodePgQueReadyEvent`): flat JSON whose values are strings and integers. A new member of
  another kind needs the reader changed first, in a release before the writer.
- A claim makes the events committed so far visible with a forced tick, at most one per
  `ForcedTickGap` (10 ms) for a route. A claim that comes sooner waits out the rest of the gap and
  then ticks. It must not skip the tick: the wake that started it is spent, and the claim would
  find the queue empty and leave the run to the next poll (`POLLER_INTERVAL`, 1 s), which is the
  second a step waited behind the step before it. `TestPgQue_ClaimWaitsOutTheForcedTickGap`
  and `TestStepHandoffLatency` (`internal/crash`, with a poll of 20 s) hold it.
- Advisory locks of limited jobs are taken in a statement before the claim statement, so the
  claim counts slots committed by whoever held the lock.
- The wake listener pings its LISTEN connection after 15 seconds of silence and gives the
  connection up when the ping fails or takes over 5 seconds, because a peer that vanished
  without a reset leaves the read blocked for hours. Every LISTEN, the first included, is
  followed by one wake, so the readers look at the queue once for anything missed while no
  connection listened. Metrics: `strait_queue_notify_ping_failures_total`,
  `strait_queue_notify_catchup_wakes_total`.
- A lease refill that its leader's context cancels is retried by a waiter whose own context is
  alive; only a throttle falls back from a lease to a single token.
- A rate limit never admits more than the bucket kept. The process-local lease is credited only
  after the transaction that took it commits: `Enqueue` (`PostgresRunWriter`, `PgQueQueue`) owns
  its transaction and settles the lease at the commit (`TryConsumeInManagedTx`), and a waiter
  behind its refill waits for that commit. A transaction the caller owns (`EnqueueInTx`,
  `TryConsumeInTx`, `TryConsumeNInTx`) spends a lease that is there and otherwise takes exactly one
  token, never filling the lease, because its rollback would hand the tokens back to the bucket
  while the lease kept them. A caller that reports how its transaction ends (`WithTxEnd`, which
  the API's request transaction does) has its enqueue fill the lease at that commit instead: one
  upsert of the bucket row per lease, not per run. Without it every trigger of a project upserts
  the one bucket row and holds its lock until the request commits, which runs a hot project's
  triggers one at a time. A refused enqueue settles at once with nothing credited. The lease
  is the transaction's own: its first enqueue takes a lease from the bucket row, its later enqueues
  spend it before they touch the row, and the tokens it did not spend reach the process lease
  at the commit (a rollback returns them to the bucket row and credits nothing). It does not
  go through the process's one refill at a time and no enqueue of the transaction waits for it:
  the lease is credited only at the transaction's own commit, so a request that waited for it
  would wait for itself (a prefix event send that resumes many workflow runs enqueues many on
  one request transaction, and a request that held the whole bucket would otherwise be
  throttled 32 tokens short).
- A request that triggers one run takes its token before it begins its transaction
  (`PgQueQueue.AdmitEnqueue`, then `WithAdmittedEnqueue` on the context the transaction begins
  from). The take is a statement of its own on the pool, which spends a lease token when the
  process has one, so the bucket row is locked for that statement and the request holds one
  connection at a time. The enqueue spends the advance token first (`spendAdmitted`). A token the
  request does not spend is not returned: admission is stricter, never looser.
- A transition that creates many runs over its life tops the lease up before it begins
  (`PgQueQueue.PrepareLeases`, `Backpressure.PrepareLease`): when the process lease of a project holds
  fewer than eight tokens, one statement of its own on the pool takes a whole lease and credits all of
  it to memory. The workflow's step ends call it with no transaction held, so the transaction spends
  lease tokens, takes none from the bucket row, and does not lock the row until its commit. It is
  best effort: a bucket that cannot give tokens leaves the lease as it was, and the enqueue that
  needs a token asks the bucket itself and is throttled there. The runs a transition creates
  together (`EnqueueThrottledBatchInTx`, `EnqueueAcceptedBatchInTx`) are admitted by
  `consumeForRuns`: from the tokens the transaction's own refill left over, then from the process
  lease when it holds all of the batch, and only then from the bucket row, which on a transaction
  that reports its end takes a whole lease. A batch the lease holds only part of is not split: the
  bucket takes all of it, and a batch it cannot hold is refused whole.
- `project_rate_limits` has no index on `updated_at`, and its pages are filled to 50 percent: a take
  rewrites the one row of a project, and an index on any column it sets would make every take write a
  new entry. `SampleAvailableTokens` sorts the rows (one per project) once per sample instead.
- A single statement commits by itself, so it must not create a run that is left uncounted or
  without its event: it divides by the number of rows each write returned, and the error rolls
  it back (`store.ErrRunWriteMissed`). The enqueue then takes a transaction. This happens when
  a usage lease was taken back or a canary sends an HTTP job's run to a worker queue.
- The single statement needs a backpressure token the process already holds, so about one
  enqueue in `LocalLeaseSize` takes a transaction to refill it. A run with a key, an exact
  usage check, a worker run, or one not due by the process clock takes a transaction too: the
  database clock decides its state, so the event is sent once that is known.
- Several processes set up the same route at the first trigger. Every step of `ensureRoute`
  must succeed when another process got there first. A consumer name is unique across every
  queue, so registration locks the consumer name, not the queue name.
- `specs/claim` models the claim, the acknowledgement, and the retry release.
  `specs/returnbatch` models parking, release and returning the rest of a batch, with a lost
  return and a crash. `specs/queueroute` models the route setup.

## Testing

Unit tests drive the dequeue through a mock `store.DBTX`; `-tags integration` runs against
Postgres, and `internal/crash` kills real processes around claims. Benchmarks:
`BenchmarkDecodePgQueReadyEvent` and `BenchmarkLimitBoundCycle` (`rt/op` is round trips,
`returned/op` events handed back), and `BenchmarkTriggerOneProject`.
Scenario prefix: RUNS.

## Changing it

A change to the claim or the acknowledgement changes `specs/claim`, and one to parking or
releasing changes `specs/returnbatch`. A change to the payload
keeps the old form readable while events written by the previous release can still be
delivered.
