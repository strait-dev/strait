# runs

This module owns how a run comes into being and is the interface to runs by tenant scope. The API,
the cron scheduler, the debounce poller, the batch flusher and event dispatch create
runs through `Triggerer`, so one set of rules decides whether a trigger creates a run.

## Interface

- `NewRun(job, Spec)` builds a run: identity, version, queue and dispatch mode from the job, and
  `scheduled` or `queued` by the run's time. `Spec.JobDefaults` adds the job's tags and default run
  metadata under the run's own and a start deadline (`StartDeadline`: the caller's TTL, the job's,
  `DEFAULT_RUN_TTL_SECS`, then the attempt timeout plus a minute). Trigger, bulk trigger, event
  dispatch, replay, and batch flush in the API set it. A spawned or continued run and a
  run of an undo job do not, so they never expire in the queue. `Spec.OwnMetadata` hands the
  run its metadata map: `NewRun` keeps that map and merges job defaults into it in place, so the
  caller must not keep, read or mutate it after the call. Without it, `NewRun` returns an
  independent map.
- `Triggerer.Trigger(ctx, TriggerRequest)` creates the run or returns the one that already holds its
  idempotency key (`TriggerResult.Existing`). `TriggerRequest.Run.Status` decides the path: `waiting` is stored
  without the queue, anything else is enqueued.
- `Triggerer.CreateBatch(ctx, IntakeRequest)` is the run intake: it creates the runs one request asks
  for on the caller's transaction, in a number of statements that does not grow with them, and answers
  for each in order (`IntakeResult`). A run whose key is held, by an earlier request or by an earlier
  run of the same one, answers with the holder and `Existing`. Any other refusal fails the request and
  the caller rolls back. The caller checks the job, the dead-letter cap and the counted limits first.
  Runs of more than one project or job are refused with `ErrMixedBatch` before anything is written.
- `Triggerer.ExistingByKey(ctx, scope, jobID, keys)` is `Existing` for many keys of a job.
- `Triggerer.TriggerAcceptedBatch(ctx, tx, runs)` enqueues many already accepted runs with one
  write, for the schedule leader. It needs `WithBatchQueue`, and one refusal fails them all.
- `Triggerer.Existing(ctx, jobID, key)` is the same key lookup, for a caller that must answer a
  repeated trigger before it runs its own admission checks.
- `Triggerer.CheckDeadLetterLimit(ctx, projectID, jobID)` is for sources that accept a trigger now
  and create the run later.
- `CheckJob(job)` is the job-state rule: disabled before paused.
- `Admission` holds the limits a new run must pass. `CheckCostBudget` checks the project's daily
  cost budget. `Guard(ctx, job, quota, fn)` checks the queued and executing quotas and the job's
  rate limit and calls `fn` in the transaction that holds them; `CountQueued`, `CountExecuting` and
  `CountRunsSince` are the same counts for a caller that checks many items at once.
  `GuardProject(ctx, tx, projectID, quota)` is `Guard` for a run with no job, a workflow run: it takes the
  same lock and counts the run quotas inside the caller's transaction.
  `AdmitChild(quotas)` is the `store.WorkflowChildAdmit` the timer of an invoke asks before it starts a child:
  the daily cost budget and the run quotas, counted in the batch's transaction after the batch took the
  admission lock before any run. At a limit it reports false; there is no job rate limit and no priority.
  `TxProjectQuotas` reads the quotas in that transaction.
- `PublishRejections(ctx, tx, rejections...)` records triggers dropped for good as
  `trigger.rejected` events, in the transaction that drops them. `RejectionReason(err)` names a
  refusal for such an event; event dispatch and the scheduler share the names.
- `PublishEventRejections(ctx, tx, event, outcomes)` does the same for the event triggers that did not start a run.
- `Service` adds `Get`, `List` and `Cancel`, each by `store.TenantScope`. `List` returns summaries:
  `Get` is what reads a run's payload, result and execution trace.
- `Controls` (`NewControls(ControlsConfig)`) cancels, pauses, resumes and replays a run of any kind by id:
  `Cancel`, `Pause` and `Resume` answer an `Outcome`, `Replay` a `Replay`, and `Find` only a `Ref`. It finds the
  run in the scope of the caller and calls the `Kind` of it. `JobKind` is here, `pipelines.RunKind` and
  `workflows.RunKind` are in their modules.
- `Controls.CancelAll` and `Controls.ReplayAll` do the same for runs of several kinds in one transaction, with
  one answer for each id in the order asked. A cancel ends every unfinished run or none. A replay that is
  refused does not hold the others back. A deadlock or a lost connection fails the whole request.
- `ReplayRequest.From` is `start`, `unfinished` or `step`. Only a pipeline run takes the last two, and only a
  job run takes a `Version` or a `Checkpoint`. Anything else is `ErrNotSupportedByKind`.

Errors: `ErrInvalidTrigger` (as `*InvalidTriggerError` with `job_disabled`, `job_paused` or `payload_too_large`),
`ErrLimitReached`, `ErrDeadLetterFull`, `ErrQueuedRunLimit`, `ErrExecutingRunLimit`, `ErrJobRateLimit`,
`ErrCostBudget` (each an `ErrLimitReached`), `ErrAdmissionBusy` (the locks were held too long, so
the trigger may be sent again), `ErrJobNotFound`, `ErrRunNotFound`, `ErrMixedBatch` (as
`*MixedBatchError` with the first run that differs). Controls add `ErrInvalidRunStatus` (as
`*InvalidStatusError` with the status), `ErrNotSupportedByKind`, `ErrInvalidReplay`, `ErrReasonTooLong`,
`ErrRunTargetOutOfReach`, `ErrReplayTargetMissing`, `ErrReplayTargetDisabled` and `*AlreadyReplayedError`, with the id of
the first replay.
A queue refusal (throttled, usage limit) passes through unchanged.

A caller must know:

- An idempotency key holds for 24 hours from the first trigger, and longer while its run is
  unfinished or ended `expired`. A repeated key returns the first run whatever the new body says,
  also when that run ended in `dead_letter` or `canceled`.
- With a nil store, `Trigger` returns `domain.ErrIdempotencyConflict` for a held key. Schedule,
  debounce and batch sources derive their keys, so a held key means the run was already created.
- `TriggerRequest.Tx` makes the run commit with the caller's other writes.
- `Guard` takes the project's admission lock (`store.ProjectAdmissionLockKey`, a pair of int32
  taken with `pg_advisory_xact_lock(int, int)`), then the settings row, then the job row, for a
  project or job with a count limit. A schedule fire and a debounce take the same advisory lock
  alone, so a fire and a trigger cannot both take the last free place. Model: `specs/admission`.
  Take the locks in that order or not at all, and take several projects' locks with
  `store.LockProjectsAdmission`, which orders them. The key is a 64-bit hash of the project id in
  the two-integer lock space that nothing else uses, so it can meet only another project's key,
  which makes two projects wait for each other and changes nothing else.
- The timeouts, the locks and the first count of `Guard` travel in one round trip. The claim of a key
  and the insert follow, and the commit carries the rest. Under read committed each statement of a
  pipeline takes its own snapshot, so a count sent behind the lock still sees what the last holder
  committed. An admission at a stricter isolation level would not.
- The counts of `Guard` stop at the limit they are compared with, so a trigger costs the same with any
  backlog. A count below the limit is exact, and one at the limit refuses, so the limit stays exact.
- Each wait for a lock of `Guard` ends after 200 ms, before the 250 ms bound of a statement, so contention
  is `ErrAdmissionBusy` and not a canceled statement.
- `Trigger` checks no counted limit. A caller that creates a run when asked wraps it in
  `Admission.Guard` and passes the guard's transaction on as `TriggerRequest.Tx`.
- An event's run (`domain.TriggerEvent`) pairs with its job's upstream runs by
  `dependency_key` alone: its idempotency key names the event, which no upstream run shares.

- What the status of a run allows:

  | Operation | Job run | Pipeline run | Workflow run |
  |---|---|---|---|
  | cancel | unfinished | unfinished | unfinished |
  | pause | `running` | `running` | `queued`, `waiting`; a `running` one when its call ends |
  | resume | `paused` | `paused` | `paused` |
  | replay | any final status | any final status | any final status, but no cleanup run |

  A cancel of a `canceled` run and a pause of a `paused` one succeed with `Changed` false, and the cancel ends
  what was left below it. `CancelAll` answers the same way.
- **A replay makes a new run** and never moves the old one, so a live run is never put back in the queue. A dead
  letter is replayed once, and a repeat is an `*AlreadyReplayedError` before any limit counts it. A run that ended another way gets a new replay each time.
- Every store under `Controls` routes its statements into the transaction of the context
  (`store.NewWithContextRouting`). Another one would wait for the locks of its own request.
- Audit events, metrics and wire errors are the caller's, from the answers.

## Hides

How a key is claimed, and that a waiting run is inserted without a ready event.

## Seams

- `Queue`, `BatchQueue`, `IntakeQueue`: the PgQue queue in production, fakes in tests. Real.
- `TriggerStore`, `RunStore`, `deadletter.Counter`, `AdmissionStore`: `*store.Queries`
  in production, fakes in tests. Real.
- `Kind`: `JobKind`, `pipelines.RunKind` and `workflows.RunKind`. Real. Each joins the transaction of the context.
- `BulkLocks`: `pipelines.RunKind`, which knows the pipeline runs of a job run.
- `TreeLocker` and `ReplayFinder`: the lock of everything a cancel may move, also in other projects below a workflow
  run, and the first replay of a dead letter. Both are statements of the store.
- `JobCanceler`: `pipelines.StepCallback`, which cancels a job run with the runs below it and moves its step.

## Edges

Imports `deadletter`, `domain`, `events`, `store` and `usage`. Imported by `rest`, `triggers`, `pipelines`, `workflows`,
`scheduler` and `cmd/strait`, so this module imports neither `pipelines` nor `workflows`.

## Data

Writes `runs` and `trigger_keys` through the queue and `store`. Reads dead-letter counts, run
counts, the day's cost and project quotas.

## How it works

1. `CheckJob`, when the caller passes the job.
2. The dead-letter cap, unless the trigger was accepted earlier. A held key still replays its run.
3. A waiting run claims its key, runs `Admit` and is inserted, in one transaction. Any other run is
   enqueued; the queue claims the key in the insert transaction.
4. A key conflict resolves to the run that holds the key.

`CreateBatch` does steps 3 and 4 for all runs of a request at once: one claim of every key, one insert,
one admission and one send per route, then one lookup of the runs that held a key.

## Invariants and gotchas

- The key row and the run commit together. A rolled back trigger leaves no key behind.
- The model of the key claim is in `specs/triggers`.
- A bulk request takes every lock before it moves the first run, in the order of `specs/bulk-kinds`. A cancel
  decides on the status it reads under those locks.
- The dead-letter cap refuses triggers only under `DLQ_OVERFLOW_POLICY=reject`.
  `deadletter.Limits.RefusesTrigger` decides it, and under `drop_oldest` nothing is counted.

## Testing

Unit tests use fake stores and queues. Integration tests (`integration` tag) use PostgreSQL and the
real queue. Scenario IDs are `RUNS-*`.

## Changing it

Update the callers in `rest`, `triggers`, `scheduler` and `cmd/strait`, this README, `docs/architecture/run-lifecycle.md`, and
`specs/triggers` when the key rule changes.
