# worker

The executor: the loop that claims queued runs, calls customer code, and writes each run's outcome. It
owns the claim loop and its wake gap, the pool that bounds concurrent calls, the heartbeat that keeps a
claim alive, the endpoint guards (circuit, health, gate, per-job bulkhead), retries, snoozes and timeouts,
the completion group commit, the cost debt of a finished run, and the drain on shutdown. It never runs
customer code: an HTTP job is a signed POST through `internal/dispatch`, and a worker-mode job is a task
streamed to a connected gRPC worker. `cmd/strait` builds one `Executor`, in `engine` and `all` modes;
`internal/workers` calls `FinalizeWorkerRunResult`, through its own interface, for results that arrive
off the call path, also from the pass over late results that one process at a time makes.

## Interface

- `NewExecutor(ExecutorConfig)` builds the executor; `Run(ctx)` polls until `ctx` ends; `Drain(ctx)` shuts
  it down in the order that loses no claimed run; `Shutdown(ctx)` is the second half of `Drain` and writes
  every held completion. `Use` adds execution middleware and `Subscribe` adds a run lifecycle subscriber,
  both before `Run`.
- `FinalizeWorkerRunResult(ctx, task, result)` applies worker-mode completion to a
  result that arrived outside the dispatch wait (a late `TaskResult`, or one a reconnecting worker reported).
- `NewPool(concurrency, ...PoolOption)` is the bounded executor pool (`WithQueueSize`), on `pool.Pool` of
  tick. `Shutdown(ctx)` returns when `ctx` ends and cancels no call.
  `NewHeartbeatManager` beats for the claims in flight. `NewShardedBulkhead` limits concurrent calls per job
  over 64 lock shards.
- Seams the config supplies: `ExecutorStore`, `queue.Queue`, `RunAdmission` (budget and concurrency check
  before a call; `ErrRunHeld` and `ErrRunRefused` say what happens to the run, any other error requeues it
  with a growing delay; a workflow run is admitted at each call with a nil job, and a `WorkflowCaller` that is
  also a `WorkflowAdmissionEnds` fails a refused claim or queues it again), `RunCostRecorder`, `PipelineCallback` (`OnJobRunTerminal`),
  `RunValues` (payloads and results in object storage), and the worker
  dispatcher.
- `SetWorkflowCaller(WorkflowCaller)`, before `Run`: a claimed run of kind `workflow` goes to it and never
  through the job path. Without one such a run keeps its claim until its lease ends. The heartbeat holds the
  claim of a workflow call while it is open, over HTTP and on a worker, as for a job attempt
  (the beatWorkflow guard of the runs and drain models). An answer to a workflow call on a worker that nobody
  waited for goes to `WorkflowCaller.FinishWorkerCall`, which ends it only under the claim of its task.

## Hides

How a poll sizes its claim, the order guards run in, the retry and snooze arithmetic, how completions are
batched, and the lifecycle event fan-out. The endpoint guard, the environment `ENDPOINT_URL` override and
`httpCall` all enforce `ENDPOINT_REQUIRE_TLS` when the deployment requires https.

## Seams

- `ExecutorStore`: `store.Queries` and mocks. Real.
- `RunAdmission`: `usage.Budgets` through `cmd/strait`, and none. Real.
- `RunCostRecorder`: `usage.RunCostRecorder`, and none. Real.
- `RunValues`: `bigvalue.Values`, and none. Real. A successful answer over 256 KB is stored through it before the run
  ends (`storeResult`), a step of a pipeline included. It stays in the run when object storage does not take it within
  10 seconds: a run never fails for where its result is kept. The value of a late answer is the
  run's too, so the undo of a pipeline can read it.
- The completion writer (`runMover`): `store.Queries.MoveRuns`. Hypothetical.

## Edges

Imports `domain`, `store`, `dispatch`, `queue`, `telemetry`, `cache`, `crypto`, `httputil`, `deadletter`,
and `crashpoint`. It knows the worker plane through `dispatch` only. Imported by `cmd/strait`.

## Data

Writes a run's state, attempt and claim through `store` (`MoveRuns`, `UpdateRunStatus`), the endpoint circuit and health score rows, and the heartbeat of
`run_attempts`. Reads jobs, job versions, environments and their endpoint overrides, pipelines and the
step run of a pipeline job. It never writes `usage_daily` or the cost ledger directly: the store records the
cost with the final move and `usage` settles what is left owed (`RunMove.Charge`).

## How it works

1. **Poll.** `Run` polls on a ticker (`POLLER_INTERVAL`, 1 s) and on wakes from the queue notifier. Wakes are held
   at least a gap apart (`QUEUE_WAKE_POLL_GAP`, 40 ms), and the wakes between polls become one poll at the end
   of the gap. The first wake after a quiet spell polls at once. The gap doubles (up to
   `QUEUE_WAKE_POLL_GAP_MAX`) while a poll claims 16 or more runs, and halves while it claims 4 or fewer
   (`nextWakePollGap`). After a full claim the backlog is claimed without waiting for a wake or the ticker: at once while a quarter
   of the slots (at most 25, `drainRoom`) are open, and otherwise when runs opened that many, but no later than `drainGap`
   (10 ms) after the last claim or `drainGather` (5 ms) after the first slot opened. A claim costs about four commits whatever its
   size, so one for each finished run would cost more than the run. A pass is full when it took all it asked for;
   one that the free slots of the workers held back is asked for again only when a run ends. A poll is skipped when memory pressure trips, the database circuit is open, or the
   pool has no free slot. When the notifier degrades, the loop polls at the degraded interval.
2. **Claim.** `dequeueRuns` asks the queue for as many runs as the pool has free slots under the limit of
   `AdaptiveConcurrency`, up to `MAX_DEQUEUE_BATCH_SIZE`, optionally by partition. Of a worker queue it asks for no more runs than its
   workers have open slots, less the runs claimed before that have not taken a slot yet (`workerSlots`). The claim runs under its own context that outlives the
   shutdown signal by `claimShutdownGrace` (5 s), because a claim cut mid-statement can commit without its
   reply being read. Every claimed run is submitted to the pool.
   A run of a worker takes a slot of the pool apart from those of HTTP runs (`WithWorkerCalls`), so slow
   endpoints and busy workers do not hold each other back. The open slots of the workers bound these runs, up to
   `MaxWorkerCalls` (2,000) a process. While database pressure holds the limit under where it started, they get
   the same share of the workers' slots (`WorkerShare`).
3. **Execute.** Each status write is fenced on the run's claim generation (`store.WithRunClaim`), so an
   attempt that outlived its lease cannot end or requeue the attempt that replaced it. In order: resolve the
   job and its policy; `admitRun`; for HTTP, `prepareHTTPDispatch` (environment endpoint override, read once a second for each environment, circuit,
   health score and gate guards, then the per-job bulkhead slot); move the run to `running`; register the
   heartbeat; call with an attempt timeout bounded by the run timeout; on success write the result, on error
   apply the retry policy or dead-letter, on timeout `handleTimeout`. A worker-mode run is dispatched to a
   connected worker instead; `ErrNoWorkerAvailable` puts the run back in the queue on the same attempt, not to be
   claimed for `noFreeWorkerWait` (1 s): the release of due runs sends it again.
4. **Waits cost no slot.** A run whose call cannot be made yet (a full or closed endpoint, a bulkhead at
   capacity, a gate that is closed) is moved back to `queued` with a wake time and holds no worker and no
   concurrency slot. A gate-closed run is parked behind the gate and spends no attempt and no snooze budget
   (`holdAtGate`, `waitRun`); a setup error that may pass (dispatch inputs not available yet, a pipeline step run not visible yet)
   spends a snooze, bounded by `MAX_SNOOZE_COUNT` and `maxSnoozeDelay` (24 h), and the wake time is held to
   the run's expiry in SQL.
5. **Complete.** `completeRunWithWebhook` builds a `store.RunMove` (the state change, the endpoint circuit to close, the dead-letter trim limits, `Charge`, and in worker mode the
   `Task` whose answer it applies) and submits it to the completion coalescer. The task closes in the statement that
   ends the run, so a crash leaves both or neither. An answer that ends no run, one that is retried or was refused,
   closes its task after it (`completeWorkerTask`).

### Completion group commit

The coalescer is a group commit for moves that finish runs: callers that arrive close together share one
`MoveRuns` statement and one commit. A caller that finds no write under way is written at once, alone; while
one is under way, the callers that follow wait up to `WORKER_COMPLETION_WINDOW` (5 ms by default, 20 ms at most)
for each other. The first caller of a batch leads: it waits, writes, and hands every caller its own result,
so it owns no goroutine and a completion is only held in memory by a caller still waiting for it. A batch
closes early at 128 moves or 4 MiB, the write has a 30 s bound, and each row is fenced on its own, so one
refused move is answered alone. The write is a transaction of its own, never the leader's. A batch takes only
callers of one scope and is written under it, so a move of a caller held to one project, as a worker session is, is
never written with the reach of the executor. A window of 0 writes every move on its own. `Drain` calls `hurry` so the pool's
tasks stop waiting for a window, and `Shutdown` drains what is held before the database pool closes.
Model: `specs/moves`.

### Cost settled inline or owed

A run owes the flat per-run cost (`domain.HTTPRunCostMicroUSD` or `WorkerRunCostMicroUSD`) if a call of it
went out, however it ends. Right before an HTTP call, `recordCall` records the call on the run's attempt
(`store.RecordCallsSent`, which also finds a run canceled since its claim); `withdrawCall` takes it back when
`dispatch.Result.NotSent` says nothing was sent. In worker mode the task assignment records it
(`CreateWorkerTask`) and `workers.WorkerDispatcher` takes it back for an assignment that never reached the
stream.

The calls that arrive while a record is being written share the next one (`callRecorder`, over `groupcommit`). A batch that
fails, because a cancel holds one of its attempts, is recorded one call at a time, so a locked run holds
back only its own call.

The HTTP record is the one round trip between a dispatch's cached inputs and its send, and it commits
without waiting for the disk (`synchronous_commit` off, local to that statement). It stays after the worker
dies, so the reaper that ends the run charges it. A database crash before the WAL writer flushes it loses
it, and that run is not charged. It is not carried by the final move instead because a cancel and the
reaper end runs without the executor, and read from the attempt whether a call went out.

The final move records the cost. If no budget of the run's project or organization applies and the run holds
no reservation, the move writes the ledger row and the day's meter itself and sets `RunMove.Charge.Settled`;
the executor remembers
that (`noteCostSettled`) and `recordTerminalRunCost` skips the run. Otherwise the move writes a debt row, and
`recordTerminalRunCost` records the cost off the completion path under a 30 s bound
(`runCostTimeout`), tracked by `costRecordWG` so shutdown waits for it. A process killed in between leaves the
debt, and `usage.RunCostRecorder.SweepOwed` records it. The semantics are in [usage](../usage/README.md).

### Work after a run ends

The cost record and the pipeline callback of a finished run each go to an `afterRunWork`: at most
`afterRunLimit` (4) of each run at once, so a burst of finished runs cannot take every connection of the
dispatch pool from the claims, the heartbeats and the completions. The rest wait in a queue bounded by
`afterRunQueueLimit` (256): adding to it never blocks, also for a callback that ends another run, and work
past the bound is refused and logged instead of growing memory without limit. A panic in one is logged with
its stack and the others still run. The bounds of 30 s start when the work starts, not when it is queued.
The pool under it is never drained, because a late worker result can still finish a run during the
shutdown; `Wait` is what a shutdown uses.

### Reads before a dispatch

A store that implements the batched reads gathers the endpoint circuit, endpoint health and adaptive job
window in `ReadEndpointDispatch`, and the project deleted check, job secrets and retry checkpoint in
`ReadDispatchHeaderInputs`, each in one database round trip. The per-execution dispatch cache remembers
a retry's missing checkpoint too, so the fallback headers do not ask for it again. When a batched read is
unavailable or fails, the executor falls back to the separate reads preserving each read's own error
handling: a failed circuit or secrets read defers the run, a failed health read lets it through,
and a failed checkpoint read leaves the checkpoint out. `readTogether` runs those separate reads at the
same time: the first read on the goroutine of the run, the others in a `tick.Run` of that run alone. It
raises a panic again, so `executeClaimed` fails that run and no other.

### Heartbeat, drain and shutdown

A claimed run beats every `HEARTBEAT_INTERVAL` (5 s) in one batch write. A run whose beats stop for
`STALE_THRESHOLD` (20 s, which is also the lease a claim gives) is taken over by the scheduler's reaper, and
the late writes of the old holder are refused by the claim fence. The manager holds a claim by run and claim
generation, so the end of an old attempt never stops the beats of a newer claim of the same run in the same
process. Heartbeats outlive the poll context and
end only when the pool is idle, and a panic in one beat does not stop the next ones, so a run draining
through shutdown keeps its claim. `Drain` stops claiming first (a poll in flight still hands its runs to a
running pool), then finishes the pool, then waits for pipeline callbacks and run cost records (10 s each),
and closes the event channel only once the pool is idle so no event of the pool is dropped (a late worker result that
ends a run after that drops its event and waits for nothing). `Drain` returns when
`WORKER_DRAIN_TIMEOUT` ends, also if a customer does not answer, and cancels no call before the process
ends. Runs still in flight then are recovered through lease expiry. Model: `specs/drain`.

## Invariants and gotchas

- **Every write is fenced on the claim.** Never write a run's state from a goroutine that did not claim it,
  and never bypass `store.WithRunClaim`. A move for a run that left its state or generation is answered
  `ErrRunConflict` and dropped.
- **A claimed run is never silently dropped.** From the claim to the move there is a place that owns it: the
  pool task, the heartbeat, the completion batch, or the lease the reaper recovers. Shutdown paths keep that
  true: claiming stops before the pool drains, and completions are written before the database pool closes.
- **The executor writes no webhook delivery.** `store` writes the one of the job's own `webhook_url` in the
  statement of any move that ends a run, and the outbox relay writes subscription deliveries from the event the move commits.
- **Dead letters trim in the move's transaction** (`DeadLetterLimits`), so a full queue never leaves an
  overflow. The cap is decided in one place (`deadletter.Cap`).
- **Retry-After floors the delay, never extends the policy.** A target's `Retry-After` is a floor under the
  policy's own delay and the policy's maximum caps it. So is the delay a declared error asks for.
- **The policy judges time on the database clock.** A claim reads that clock into `JobRun.Clock`, and
  `nextAttempt` corrects the process clock by it. A run without a sample is judged by the process clock.
- **A declared error that is not retried is an expected end.** The run ends `failed`, the circuit and the health score
  count the call as a success, and nothing is reported to Sentry.
- **A run past its deadline sends nothing.** `endPastDeadline` looks after admission, right before the call, and when
  the inputs of the call could not be read in time. The endpoint's health is not touched.
- **Worker-mode requeue is not a failure.** A disconnect that already requeued the run
  (`ErrWorkerTaskRequeued`) burns no attempt.
- **A call that reached no worker burns no attempt, if its move can be written.** `moveUnsent` tries the wait,
  or the way back to the queue when no worker was connected, for 10 seconds while the database does not answer, under the heartbeat and the claim of the run. A longer outage,
  a kill or the end of the drain budget leaves the run to stale recovery, which spends an attempt
  ([specs/unsentcall](../../specs/unsentcall/README.md)).
- **A worker's result moves only the run its claim still holds.** `settleUnappliedResult` takes any other: it
  is counted when the run had ended, kept beside the attempt it answers when the run was canceled or timed
  out, and is otherwise ignored, with a `worker_result_ignored` event on the run
  ([specs/workerresult](../../specs/workerresult/README.md)).
- **A result by reference is the run's before the run ends.** `takeResult` (`run_values.go`) makes the run an owner of the
  value in a transaction of its own, then the move writes the reference, so a run without one costs no statement more.
  A value that is missing, not the run's or not what the schema allows fails the attempt. Object storage that does not
  answer is retried like the database. After that a worker's answer stays with its task for the sweep.
- **Lifecycle events are best effort.** `emit` is non-blocking and drops with a warning when its buffer
  (`WORKER_EVENT_CHANNEL_SIZE`, 1024) is full. The state of record is the database and the relay; do not
  build a guarantee on the subscriber.
- **The concurrency limit is judged over the time between checks, never at one instant.** It grows when the
  slots were full at some moment and shrinks when the executor waited too long for a connection on average.
  Slots empty together when a batch of completions commits, and the small dispatch pool is often full for a
  moment, so one sample of either says nothing.
- **A final move writes no metadata.** The batch statement has no such field and refuses the move. The count of equal
  errors of the poison pill check goes with the retry only, where the next attempt reads it.
- **A failed budget check requeues; it does not end the run.** The wait doubles from 5 s to 5 min per failure in
  a row, counted in the run metadata, and spends no attempt.
- **Do not hold a transaction across a call.** The executor holds no transaction while it calls the customer.

### Failure modes and recovery

- **The process dies after a claim:** the heartbeat stops and the reaper takes the run over after
  `STALE_THRESHOLD`; a moved attempt's late writes are refused.
- **The process dies after the call and before the move:** the same path, and the customer endpoint may see the run
  again, and `dispatch` refuses a call with no idempotency key.
- **The process dies between the move and the cost write:** `SweepOwed` records the debt.
- **The database is slow or away, or the connection of a write is lost:** the `DBCircuit` opens and polls skip.
  Every move that ends or requeues an attempt is written again with backoff for two minutes (`retryRunWrite`, on
  the errors of `store.RetryableWriteError`); after that the reaper takes the run. The first write may have
  committed: the move is fenced on the claim, so the repeat is accepted as the same move and adds no event,
  delivery or cost ([specs/moves](../../specs/moves/README.md)). A run that was not called is handed back the same
  way for 10 s (`moveUnsent`).
- **The database cannot hold the answer** (a NUL, half of a surrogate pair, a number out of range):
  `checkRowResult` finds it before the write and the attempt fails with `dispatch.ErrUnstorableResult`, class
  `job_error`. A value that only the database refuses (`store.RefusedValue`) ends the same way. An answer in object
  storage is not checked.
- **The notifier is down:** the loop falls back to the degraded poll interval.
- Metrics and traces live in `metrics.go` and `heartbeat_metrics.go`; keep them on any new path.
  Span names and keys come from `internal/telemetry/span_table.go`.

### Tuning

| Variable | Default | Effect |
|---|---|---|
| `WORKER_CONCURRENCY` | 300 | Where the limit on HTTP runs going at once starts and returns to when idle. A start below the maximum makes a first burst wait for the limit to grow. |
| `POLLER_INTERVAL` | 1 s | Ticker poll of the executor, and the longest the release of due runs goes without a look (capped at 1 s there); must be below the heartbeat interval. |
| `WORKER_QUEUE_SIZE` | 1024 | Pool task queue; 0 is unbounded. |
| `WORKER_COMPLETION_WINDOW` | 5 ms | How long a finished run waits for others, 0 to 20 ms. `BenchmarkCompleteAtRate` shows the trade: at 1,200 runs a second, 5 ms puts 7 runs in a commit, 10 ms 13 and 20 ms 25, and the median run waits 7, 11 and 19 ms. |
| `WORKER_DRAIN_TIMEOUT` | 30 s | Grace for active work on shutdown. A gateway uses it for the calls of its workers. |
| `MAX_DEQUEUE_BATCH_SIZE` | 100 | Runs one poll claims, for HTTP and for workers each. At most 500. |
| `ADAPTIVE_CONCURRENCY_MIN`, `ADAPTIVE_CONCURRENCY_MAX` | 5, 300 | Bounds of the limit on HTTP runs going at once, at most 500. The pool has room for the maximum. Against an endpoint of 100 to 200 ms one executor on 4 CPUs shared with Postgres did 562 runs/s with 100 slots, 1,077 to 1,101 with 200, 1,400 to 1,472 with 300 and 1,289 to 1,701 with 500, where the claiming loop was busy 76 to 82% of the time. |
| `QUEUE_WAKE_POLL_GAP`, `QUEUE_WAKE_POLL_GAP_MAX` | 40 ms | The wake gap and its ceiling. |
| `DB_STATEMENT_TIMEOUT` | 30 s | A claim gives up 5 s after it (35 s without one), so a database that stops answering cannot end all claiming. |
| `HEARTBEAT_INTERVAL`, `STALE_THRESHOLD` | 5 s, 20 s | Beat interval and the lease; stale must be at least 3 times the beat. |
| `EXECUTOR_HTTP_TIMEOUT` | 5 m | Attempt timeout of a job without one of its own. It does not cap the timeout a job asks for. |
| `MAX_SNOOZE_COUNT` | 50 | Snoozes one run may take for a setup error. |
| `ADAPTIVE_TIMEOUT_ENABLED` | false | Stretch a timeout from the job's p95. |
| `DEFAULT_JOB_MAX_CONCURRENCY` | 0 | Per-job cap when the job sets none; 0 is none. |
| `MEMORY_PRESSURE_THRESHOLD_PCT` | 0 | Skip polls under memory pressure; 0 disables. |
| `WORKER_PARTITIONS`, `WORKER_PARTITION_WEIGHTS` | none | Partitions this worker claims. |

The complete list with defaults is on the
[environment variables page](../../../docs/configuration/environment-variables.mdx). Throughput and latency
figures are in [capacity](../../docs/perf/capacity.md); do not copy them here.

## Testing

Unit tests use a mock `ExecutorStore`, a fake queue and `httptest` endpoints. Integration tests
(`-tags integration`) run the executor against Postgres. `internal/crash` (`-tags crash`) kills real worker
processes at the `crashpoint.Worker*` points: `WorkerAfterClaim`, `WorkerBeforeDispatch`,
`WorkerAfterDispatch`, `WorkerBeforeComplete`, `WorkerAfterComplete`, `WorkerBefore/AfterCompletionBatch` and
`WorkerBefore/AfterRetrySchedule`, and `TestRunCostKilledAfterResult` covers the cost debt. Models:
`specs/moves` (the coalescer and the batch statement), `specs/drain`, `specs/claim`, `specs/gatepark`,
`specs/webhookbreaker`, `specs/runcost`, `specs/runs`. Scenario ID prefix: `RUNS` (and `DUR`).

## Changing it

A change to the move, the fence or the batch changes `specs/moves` and `specs/runs`; one to the drain order
changes `specs/drain`. A new guard goes in `checkEndpointGuards` before the bulkhead slot, not after the run
is `running`. Reuse these patterns; do not fork dispatch for a new mode.

What not to do: do not write a run's state without the claim; do not hold a window longer than 5 ms or add a
goroutine to the coalescer; do not write webhook deliveries here; do not call `usage` or the cost ledger
from the completion path beyond `RunCostRecorder`; and do not change the shutdown order (stop claiming, finish the
pool, write held completions, then close the pools) without `specs/drain`.
