# queue

The ready path of a run: inserting a run with its ready event, and claiming runs from PgQue.
It also holds the enqueue outbox writer, enqueue backpressure, and the queue wake listener.
The API, the worker, the scheduler, the workflow engine, and `cmd/strait` call it.

## Interface

`NewPgQueQueue(db, runWriter, PgQueConfig)` returns the one `Queue`.

- Enqueue: `Enqueue`, `EnqueueInTx`, `EnqueueBatch`, `EnqueueBatchInTx`, `EnqueueExisting`.
  A queued run and its ready event commit together. `PgQueConfig.RunAdmission` counts and
  limits new runs inside that transaction.
- Claim: `Dequeue`, `DequeueN`, `DequeueNByProject`, `DequeueNForWorkerQueues`. A returned run
  is `running`, with an open attempt and a slot.
- Loops the caller runs: `RunTicker` (ticks, redelivery of returned events, table rotation),
  `ActivateDueRuns` (due delayed runs, retries, snoozes), `ReconcileReadyRuns` (queued runs
  whose ready event is gone), `RequeuePausedJobRuns`.
- Errors: `ErrEnqueueThrottled` (`AsThrottled`), `ErrEnqueueTerminal` (`AsTerminalEnqueue`),
  `ErrCircuitOpen`, `ErrOutboxJobNotFound`.

The database handle of a consumer must send batches (`pgxpool.Pool` does): a claim is one
batch. A tick must run in another transaction than the send it should see.

## Hides

PgQue queue names and routes, batches and their acknowledgement, the ready-event payload, and
the claim statement.

## Seams

- **Database** (`store.DBTX`): the pool, and mocks in unit tests. Real.
- **Run admission** (`RunAdmission`): `UsageRunAdmission`, and none. Real.

## Edges

Imports `store`, `domain`, `dbscan`, `usage`, `crashpoint`. Imported by `api`, `worker`,
`scheduler`, `workflow`, `telemetry`, `testutil`, and `cmd/strait`.

## Data

Writes `runs`, `run_attempts`, `run_slots`, `strait_pgque_ready_events`,
`strait_pgque_routes`, and `enqueue_outbox`, and reads `jobs`. The `pgque` schema is the
vendored SQL installed by migration `000001_extensions_pgque`. Strait's own functions over the
snapshot, `pgque.nack_many` among them, are at the end of that file.

## How it works

1. Enqueue inserts the run and sends one `run.ready` event naming the run and its ready
   generation to the queue of its route (HTTP, or one per worker queue).
2. A tick turns the events committed since the last tick into one batch.
3. A consumer reads the whole batch and claims from it with one round trip: the claim moves a
   run to `running` only while it is queued at the generation its event names.
4. When a batch yields at least one claim, the events of runs still queued stay in the batch
   for the next call. When it yields none, they are all returned for redelivery after
   `NackDelay`.
5. A batch with nothing left is acknowledged, after the claim committed.

### Costs

| Operation | Database round trips |
|---|---|
| Claim from one batch | 1 for the claim, plus reading and acknowledging the batch |
| Return a batch that yields no claim | 1, however many events it holds |
| Redeliver returned events | 1 for every 10 events |

`strait_queue_pgque_returned_events_total` counts returned events by `reason`
(`not_claimable`, `invalid`). A steady `not_claimable` rate is a backlog behind a limit;
any `invalid` is a payload this binary cannot read. A return that fails counts in
`strait_queue_pgque_background_errors_total{operation="nack"}` instead.

## Invariants and gotchas

- An event whose run left the generation it names is stale and is dropped with the batch.
- A returned event that has been delivered more often than the queue allows (5 retries) goes
  to `pgque.dead_letter`; `ReconcileReadyRuns` sends a new event once the run's ready marker
  is stale (`ReadyEmitStaleAfter`). A run held behind a limit goes through this repeatedly.
- `pgque.nack` reads its whole batch twice per event, so return events with
  `pgque.nack_many`, never one at a time.
- The ready-event payload is written and read by hand (`marshalPgQueReadyEventText`,
  `decodePgQueReadyEvent`): flat JSON whose values are strings and integers. A new member of
  another kind needs the reader changed first, in a release before the writer.
- Advisory locks of limited jobs are taken in a statement before the claim statement, so the
  claim counts slots committed by whoever held the lock.
- `specs/claim` models the claim, the acknowledgement, and the retry release.
  `specs/returnbatch` models returning the rest of a batch, with a lost return and a crash.

## Testing

Unit tests drive the dequeue through a mock `store.DBTX`; `-tags integration` runs against
Postgres, and `internal/crash` kills real processes around claims. Benchmarks:
`BenchmarkDecodePgQueReadyEvent` and `BenchmarkDequeueLimitBound` (`rt/op` is round trips).
Scenario prefix: RUNS.

## Changing it

A change to the claim or the acknowledgement changes `specs/claim`. A change to the payload
keeps the old form readable while events written by the previous release can still be
delivered.
