# crashpoint

Named kill points on the run, trigger, requeue, recovery, schedule fire, pipeline transition, timer,
workflow, and delivery paths. The modules that own those paths call `Hit(point)` at each point; the crash harness in
`internal/crash` arms points to kill a process there.

## Interface

- `type Point string`: a kill point's name. `Hit` takes a `Point`, so a caller outside this
  package passes one of the constants below, and a misspelled name is a compile error.
- `Hit(point Point)`: a no-op in a normal build. Built with `-tags crash`, it kills the
  process with SIGKILL when `EnvVar` arms `point` and a random draw falls under its
  probability. Before the kill it writes `HitMarker` and the name to stderr. When the process
  cannot signal itself it exits with status 137, so it still never runs past the point.
- `EnvVar` is `STRAIT_CRASHPOINTS`, the variable that arms points. `HitMarker` is the line
  prefix `strait crashpoint hit: `, which the harness scans for in a process's logs.
- `Names() []Point` and the point constants:

| Constant | Name | Where |
|---|---|---|
| `WorkerAfterClaim` | `worker.after_claim` | after the executor claimed a batch, before the pool gets it |
| `WorkerBeforeDispatch` | `worker.before_dispatch` | run is `running`, before the endpoint call |
| `WorkersAfterTaskRow` | `workers.after_task_row` | the row of a worker task committed, neither the worker's stream nor its gateway told |
| `WorkersAfterDeliveryClaim` | `workers.after_delivery_claim` | a gateway claimed tasks, none of them queued on a stream |
| `WorkersAfterSend` | `workers.after_send` | an assignment written to a worker's stream, its answer not read |
| `WorkersAfterResultRow` | `workers.after_result_row` | a gateway stored a worker's answer in the task row, the engine that waits for it not told |
| `WorkerAfterDispatch` | `worker.after_dispatch` | endpoint replied, result not saved |
| `WorkerBeforeComplete` | `worker.before_complete` | before the terminal completion write, for every outcome (completed, failed, timed out), so it also fires when the write then fails and is retried |
| `WorkerAfterComplete` | `worker.after_complete` | only after the terminal completion write succeeded, for every outcome |
| `WorkerBeforeRetrySchedule` | `worker.before_retry_schedule` | before a failed attempt's retry is scheduled |
| `WorkerAfterRetrySchedule` | `worker.after_retry_schedule` | retry row written, run not back to `queued` |
| `QueueBeforeEnqueueCommit` | `queue.before_enqueue_commit` | inside an enqueue transaction: run and PgQue ready event written, not committed |
| `APIAfterIdempotencyCommit` | `api.after_idempotency_commit` | request succeeded under a pending idempotency key in a request transaction; the transaction committed the work and the key's result; response not written |
| `APIBeforeIdempotencyComplete` | `api.before_idempotency_complete` | request succeeded under a pending idempotency key without a request transaction; result not saved on the key |
| `QueueBeforeEnqueueExisting` | `queue.before_enqueue_existing` | a run already moved back to `queued` (worker requeue, worker disconnect recovery, replay), ready event not sent |
| `WorkerBeforeCompletionBatch` | `worker.before_completion_batch` | two or more finished runs gathered into one batch, statement not sent |
| `WorkerAfterCompletionBatch` | `worker.after_completion_batch` | that batch committed, no caller answered |
| `WorkerBeforeHandoffBatch` | `worker.before_handoff_batch` | a handoff worker took two or more finished runs, none handed on to its pipeline |
| `SchedulerBeforeStaleMoves` | `scheduler.before_stale_moves` | the reaper decided where its stale runs go, statement not sent |
| `SchedulerAfterStaleMoves` | `scheduler.after_stale_moves` | stale runs moved and the dead-letter queue trimmed; pipeline callbacks not done |
| `PipelineAfterEventsReceived` | `pipeline.after_events_received` | inside the transaction that resumes a batch of event waits: waits marked received and their steps completed, steps not counted or advanced |
| `PipelineRunCreated` | `pipeline.run_created` | inside a pipeline trigger: the run, its steps and event written, its first job runs not |
| `PipelineBeforeStartReady` | `pipeline.before_start_ready` | inside a step transition: finished steps counted, job runs of the ready dependents not created |
| `PipelineAfterValuesMoved` | `pipeline.after_values_moved` | large step values of a transition loaded and uploaded, the transaction that takes them not begun |
| `TimersBeforeWaitedRunTimeout` | `timers.before_waited_run_timeout` | inside the timeout of an event wait: wait marked `timed_out`, run not ended |
| `PipelineUndoPlanned` | `pipeline.undo_planned` | in the undo timer's transaction: plan saved, first undo jobs not created |
| `PipelineUndoStepsStarted` | `pipeline.undo_steps_started` | in the undo timer's transaction: undo jobs created, nothing committed |
| `PipelineUndoEnded` | `pipeline.undo_ended` | in the undo timer's transaction: end of the undo recorded and held retries started, nothing committed |
| `TimersBeforeCommit` | `timers.before_commit` | in a batch of pipeline timers' transaction: every timer applied, nothing committed |
| `WaitTimersBeforeCommit` | `timers.wait_before_commit` | in a batch of workflow wait timers' transaction: waits judged and results read, waits not resolved, nothing committed |
| `WorkflowBeforeCall` | `workflows.before_call` | a workflow call claimed, read and signed, its request not sent |
| `WorkflowBeforeStepSave` | `workflows.before_step_save` | a save of workflow steps over HTTP checked (its large values uploaded), no row written |
| `WorkflowAfterStepSave` | `workflows.after_step_save` | the rows of a save of workflow steps committed, the client not answered |
| `WorkflowAfterAnswer` | `workflows.after_answer` | the endpoint answered a workflow call, the end of the call not written |
| `SchedulerAfterScheduleAdvance` | `scheduler.after_schedule_advance` | inside the schedule fire transaction: schedules moved to their next times, no fire claimed or admitted |
| `SchedulerBeforeFireCommit` | `scheduler.before_fire_commit` | inside the schedule fire transaction: fires claimed and runs written, not committed |
| `WebhookAfterClaim` | `webhook.after_claim` | a claim leased webhook deliveries, no request started |
| `WebhookAfterSend` | `webhook.after_send` | a webhook attempt got its answer or error, outcome not written |
| `NotificationAfterClaim` | `notification.after_claim` | a claim leased notification deliveries, none sent |
| `NotificationAfterSend` | `notification.after_send` | a notification was sent, outcome not written |
| `LogDrainAfterClaim` | `logdrain.after_claim` | a claim leased a log drain, batch not read |
| `LogDrainAfterSend` | `logdrain.after_send` | a log drain batch was sent, cursor not moved |
| `ExportAfterWriteDown` | `export.after_write_down` | an analytics export batch was written down, nothing sent |
| `ExportAfterInsert` | `export.after_insert` | ClickHouse answered an insert of the batch, events not marked |

- `Parse(spec) (map[Point]float64, error)` (crash build): reads the spec. Entries are comma separated `name=probability`
  with probability in [0, 1]; a bare name means 1; `*` sets every point; a later entry
  overrides an earlier one, so `*=0.01,worker.after_claim=0.5` raises one point.

## Hides

How the spec is read (once, on the first `Hit`) and how the kill is sent.

## Seams

One real seam chosen at build time: `crashpoint_off.go` (`!crash`) and `crashpoint_on.go`
(`crash`).

## Edges

Called by `internal/worker`, `internal/queue` (enqueue and re-sending a ready event),
`internal/workers` (the task row of a run sent to a worker, and its answer), `internal/rest` (idempotency middleware), `internal/scheduler` (the stale-run pass and the schedule
fire transaction), `internal/pipelines` (step transition and timer batch), and `internal/webhook`,
`internal/notification` and `internal/logdrain` (the claim and the outcome of a delivery), `internal/events` (the
analytics export), and `internal/workflows` (a workflow call, a save of steps and a batch of wait timers). Read by
`internal/crash` for the names and the hit marker.
Imports only the standard library.

## Data

None.

## How it works

1. The first `Hit` parses `STRAIT_CRASHPOINTS`.
2. Each `Hit` looks up its point, draws a random number, and on a hit writes the marker
   line and sends SIGKILL to its own process.

## Invariants and gotchas

- A bad spec (unknown name, bad probability) exits the process with code 2 on the first
  `Hit`, so a typo never turns the kills off silently.
- A normal build compiles `Hit` to an empty function: no environment read, no cost.
- The crash build uses `syscall.Kill` and so builds on Unix only.

## Testing

`crashpoint_off_test.go` proves the no-op with every point armed. `crashpoint_on_test.go`
(`-tags crash`) tests `Parse` and re-runs its own test binary to prove the SIGKILL, the
marker line, unarmed points, and the bad-spec exit. `crashpoint_sites_test.go` (any build)
parses the module's Go source and fails unless every `Names()` entry has exactly one `Hit` call
site, with a constant as its argument.

## Changing it

A new point needs its constant, an entry in `Names()`, this table, and its one call site; the
site test fails without any of them. The
crash harness picks it up through `*`.
