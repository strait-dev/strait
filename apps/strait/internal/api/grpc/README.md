# grpc

The gRPC worker plane: the server that holds connected customer workers' streams, sends them
runs, and records what they answer. The API module's [README](../README.md) says where it sits
in a request; `internal/worker` reaches it through `internal/dispatch`.

## Interface

- `Server` (`NewServer`, `Serve`, `GracefulStop`): `WorkerService.StreamTasks`, one
  bidirectional stream per worker. The messages are defined in
  [worker.proto](../../../proto/worker/v1/worker.proto).
- `WorkerDispatcher`: picks a worker from the `ConnectionRegistry`, sends the assignment and
  returns the worker's answer as a `workertask.Result`. `CompleteWorkerTask` closes the
  assignment once the run holds it. `ErrNoWorkerForQueue` leaves the run queued.
- `WorkerRunResultFinalizer`: owns the run's move for a result that arrives with no dispatcher
  waiting for it. Wire it with `SetRunResultFinalizer`: the worker plane has no run state
  machine of its own, so until then the sweep finalizes the stored result.
- `ConnectionLimit`: the connect-time gate on streams. A nil value admits every worker, and a
  connected stream is never evicted to make room.
- `ReadyRunEnqueuer`: emits the ready event for a run that recovery put back in `queued`.

## Invariants and gotchas

- `NewServer` refuses a nil publisher, and refuses to start when TLS is configured and cannot
  load, so API keys never cross in plain text by accident.
- A worker authenticates with an API key that has the `workers:connect` scope. Every statement
  of the session runs under the key's project, and a result for another project's run is
  refused.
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
  from the heartbeat, not from the batch ([specs/workerliveness](../../../specs/workerliveness/README.md)).
- A worker lifecycle audit event is committed before its stream counts as connected
  ([specs/auditgroup](../../../specs/auditgroup/README.md)).

## Testing

Unit tests over fakes, and integration tests (`-tags integration`) against Postgres and Redis.
The crash harness drives the stream from a fake worker (`crash.WorkerClient`).
