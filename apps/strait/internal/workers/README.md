# workers

The gRPC worker plane: the server that holds connected customer workers' streams, sends them
runs, and records what they answer. A `gateway` process serves it, or an
`all` process beside the [API](../api/README.md); the executor in `internal/worker` reaches it through `internal/dispatch`.

## Interface

- `Server` (`NewServer`, `Serve`, `GracefulStop`): `WorkerService.StreamTasks`, one
  bidirectional stream per worker. The messages are defined in
  [worker.proto](../../proto/worker/v1/worker.proto).
- `WorkerDispatcher`: picks a worker from the `ConnectionRegistry`, sends the assignment and
  returns the worker's answer as a `workertask.Result`. `CompleteWorkerTask` closes the
  assignment once the run holds it. `ErrNoWorkerForQueue` leaves the run queued.
- `WorkerRunResultFinalizer`: owns the run's move for a result that arrives with no dispatcher
  waiting for it. Wire it with `SetRunResultFinalizer`: the worker plane has no run state
  machine of its own, so until then the sweep finalizes the stored result.
- `ConnectionLimit`: the connect-time gate on streams. A nil value admits every worker, and a
  connected stream is never evicted to make room.
- `ReadyRunEnqueuer`: emits the ready event for a run that recovery put back in `queued`.

## Hides

Which streams are connected and how one is picked, how heartbeats, log lines and audit events are
batched, how a result finds the dispatch that waits for it, and the protocol messages themselves:
a dispatch gets a `workertask.Result`.

## Seams

- `ConnectionLimit`: real. `usage.ConnectionLimiter` in `cmd/strait`, and fakes in tests.
- `WorkerRunResultFinalizer`: one adapter, the executor, and fakes in tests.
- `ReadyRunEnqueuer`: one adapter, the queue, and fakes in tests.
- `SecretDecryptor`: one adapter, the encryptor `cmd/strait` builds, and fakes in tests.

## Edges

Imports `apikeycache`, `cache`, `config`, `crypto`, `dispatch/workertask`, `domain`, `pubsub`, `ratelimit`,
`store` and `telemetry`. Imported by `dispatch`, `worker` and `cmd/strait`. The generated protocol types in
[proto/workerv1](proto/workerv1/README.md) are open to every package. [protocol](protocol/README.md) holds the
protocol's versions, limits, message rules and error codes.

## Data

Owns `workers` (one row per worker id, with its stream lease) and `worker_tasks` (one row per
assignment, with the result it got). The SQL is in `internal/store`. It reads the run, the job and the
API key, and appends to the Record.

## How it works

1. **Connect.** `StreamTasks` authenticates the API key, waits for the registration, reads the key again,
   checks the protocol version, signs a connection token, takes a connection reservation, adds the stream
   to the `ConnectionRegistry`, writes the worker row and settles the results the worker reports from an
   earlier stream. Only then does it answer with the ack and `connected`.
2. **Deliver.** `WorkerDispatch` takes a slot on the least loaded stream of the run's queue, stores the
   assignment and queues it on the stream's send buffer. One send loop writes the buffer to the worker.
3. **Answer.** The receive loop checks each message against its bounds. A result is stored with its
   assignment, then goes to the dispatch that waits for it, or to the `WorkerRunResultFinalizer` when
   none does.
4. **End.** A stream ends when the worker leaves, its key is revoked or expires, its connection token ends
   with no refresh, an operator disconnects it, or it breaks a bound. Cleanup requeues its open assignments and marks the worker offline.
5. **Sweep.** Every node closes its silent streams and recovers the assignments of workers that no live
   node holds.

## Invariants and gotchas

- `NewServer` refuses a nil publisher, and refuses to start when TLS is configured and cannot
  load, so API keys never cross in plain text by accident.
- A worker authenticates with an API key that has the `workers:connect` scope. Every statement
  of the session runs under the key's project, and a result for another project's run is
  refused.
- Every key that cannot connect a worker gets the same answer, also one that is alive and lacks the scope.
  The reason is in the log only.
- The API key decides whether a stream lives. The connection token is an extra proof on top of it: a refresh
  reads the key from the database and not from the auth cache, and no token opens a stream. One goroutine per
  stream owns the end of the key, the end of the token and the refreshes
  ([specs/streamauth](../../specs/streamauth/README.md)).
- A stream closes when its token ends (`connectionTokenTTL`, 5 minutes after the key was last read). So a
  revocation lost without a trace ends the stream then, and a database that stays away for longer than the
  worker's retries ends it too, with a code the worker reconnects on.
- A worker states its protocol version first, and nothing is registered for one the gateway refuses. The
  version is in `workers.protocol_version`, which no API route returns.
- A stream replaced by a reconnect under the same worker ID closes with `ERROR_CODE_WORKER_ID_IN_USE`, never
  as a revoked key.
- A refusal goes through `refuse` in `refusal.go`, so the worker gets an `ErrorDetail` to act on. A refused
  field is named, and its value is not repeated.
- A store outage during authentication answers a retryable status and does not count against
  the caller's failure block.
- Recovery enqueues exactly the runs its requeue statement returned, never a list read before
  it.
- The registry is process memory, so only the executor in the same process dispatches to these
  streams.
- A stream's disconnect cleanup waits for the message handler that is running, so a result sent
  just before a close is not requeued over.
- Results of one stream are stored beside its receive loop while the node has one of its 4 extra result
  writes free (`maxExtraResultWrites`), and by the loop itself when not, so a node holds at most one
  connection of the dispatch pool for each stream and 4 more. Everything else a worker sends for a run
  waits for that run's result, and the stream's cleanup waits for all of them. A result waits for the
  queued log lines of its own run only.
- A worker's result that the database does not take is tried again for up to 25 s, which holds up only
  its own stream. If that does not help, the stream closes with `Unavailable`
  (disconnect reason `result_not_stored`) and its open assignments stay open: the worker has 30 s to
  reconnect and report the result in `in_flight_tasks`, then each waiting dispatch requeues its own.
- An answer sent to a node as it dies is lost, and the worker does not know. The sweep of any node
  gives up an open assignment whose attempt has had no heartbeat for a lease and a half, also when the
  worker is connected again: the half is the worker's time to report the result itself.
- A result PostgreSQL cannot store (a NUL character, text that is not UTF-8) fails the attempt at once, as
  an output that is not JSON does. The stored error is a fixed text.
- A result no dispatch waits for is stored with its assignment before the finalizer runs, so the
  sweep takes it over when the finalizer fails.
- A panic in a goroutine of a stream closes that stream with `Internal` (disconnect reason
  `panic`), so no stream goes on without its revocation or expiry listener.
- A node records liveness for all its streams in one batch per interval. The stored lease counts
  from the heartbeat, not from the batch ([specs/workerliveness](../../specs/workerliveness/README.md)).
- A worker lifecycle audit event is committed before its stream counts as connected
  ([specs/auditgroup](../../specs/auditgroup/README.md)).

- `credits`, `drain` and `tool_catalog` are part of the protocol, but nothing handles them yet: a registered
  worker may send them, and they are ignored and counted against the stream's message rate. A
  message this build does not know is refused, and a stream that keeps sending one closes.

## Testing

Unit tests over fakes, and integration tests (`-tags integration`) against Postgres and Redis.
The crash harness drives the stream from a fake worker (`crash.WorkerClient`). The scenario ID
prefixes are `WRK` and, for the messages, `PROTO`.

## Changing it

The protocol is a contract with deployed SDKs: see [proto/workerv1](proto/workerv1/README.md). A change to the
order of connect, deliver, answer or cleanup changes the models in [specs](../../specs/README.md) first. A
change to what `WorkerDispatch` returns changes `WorkerTarget` in `internal/dispatch` and the worker-mode
path of `internal/worker`.
