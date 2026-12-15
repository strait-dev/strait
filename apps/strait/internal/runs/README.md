# runs

This module owns how a run comes into being and is the interface to runs by tenant scope. The API,
the cron scheduler, the debounce poller, the batch flusher, event dispatch and job chaining create
runs through `Triggerer`, so one set of rules decides whether a trigger creates a run.

## Interface

- `NewRun(job, Spec)` builds a run: identity, version, queue and execution mode from the job, and
  `scheduled` or `queued` by the run's time. `Spec.JobDefaults` adds the job's tags and default run
  metadata under the run's own and a start deadline (`StartDeadline`: the caller's TTL, the job's,
  `DEFAULT_RUN_TTL_SECS`, then the attempt timeout plus a minute). Trigger, bulk trigger, event
  dispatch, replay, batch flush in the API and `Chain` set it. A spawned or continued run and a
  manual compensation run do not, so they never expire in the queue. `Spec.OwnMetadata` hands the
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
- `PublishRejections(ctx, tx, rejections...)` records triggers dropped for good as
  `trigger.rejected` events, in the transaction that drops them. `RejectionReason(err)` names a
  refusal for such an event; event dispatch and the scheduler share the names.
- `Chain` starts what a finished run chains to. `Enqueue` creates the run of a chained job;
  `TriggerWorkflow` starts a chained workflow. Both start a target once per finished run.
- `Service` adds `Get`, `List` and `Cancel`, each by `store.TenantScope`. `List` returns summaries:
  `Get` is what reads a run's payload, result and execution trace.

Errors: `ErrInvalidTrigger` (as `*InvalidTriggerError` with `job_disabled` or `job_paused`),
`ErrLimitReached`, `ErrDeadLetterFull`, `ErrQueuedQuota`, `ErrExecutingQuota`, `ErrJobRateLimit`,
`ErrCostBudget` (each an `ErrLimitReached`), `ErrAdmissionBusy` (the locks were held too long, so
the trigger may be sent again), `ErrJobNotFound`, `ErrRunNotFound`.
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
- `Trigger` checks no counted limit. A caller that creates a run when asked wraps it in
  `Admission.Guard` and passes the guard's transaction on as `TriggerRequest.Tx`.
- An event's run (`domain.TriggerEvent`) pairs with its job's upstream runs by
  `dependency_key` alone: its idempotency key names the event, which no upstream run shares.
- `Chain` does not wait for job dependencies and applies no payload schema or buffering window.
- `Chain` claims a chained workflow's key before the engine starts it. A start that fails leaves a
  claim that names no run, and the next start of the same end takes it over. The chain relay
  (`scheduler.ChainRelay`) is that next start: the move that ends a run writes a `run_chains` row,
  and the row stays until a start finishes it. Keep the key `chain:<run_id>`: it is what lets the
  inline start and the relay both try without creating two runs. The takeover also lets a start
  that stalls past the relay's grace meet the relay's start, so two starts can both reach the
  engine; `idx_workflow_runs_chain_source` lets only one create the run, and the other returns as
  a repeat (`domain.ErrChainAlreadyStarted`). A chained job needs no such index: its key and its
  run are written in one transaction.
- An error from `Chain` that wraps `domain.ErrChainRefused` is a refusal: the project's workflow
  policy forbids the chained workflow. The chain is not tried again.

## Hides

How a key is claimed, and that a waiting run is inserted without a ready event.

## Seams

- `Queue`, `BatchQueue`, `IntakeQueue`: the PgQue queue in production, fakes in tests. Real.
- `TriggerStore`, `RunStore`, `deadletter.Counter`, `AdmissionStore`, `ChainStore`: `*store.Queries`
  in production, fakes in tests. Real.
- `WorkflowStarter`: the workflow engine, handed in by `cmd/strait`. Real.

## Edges

Imports `deadletter`, `domain`, `events`, `store` and `usage`. Imported by `api`, `scheduler` and `cmd/strait`.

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
- The dead-letter cap refuses triggers only under `DLQ_OVERFLOW_POLICY=reject`.
  `deadletter.Limits.RefusesTrigger` decides it, and under `drop_oldest` nothing is counted.

## Testing

Unit tests use fake stores and queues. Integration tests (`integration` tag) use PostgreSQL and the
real queue. Scenario IDs are `RUNS-*`.

## Changing it

Update the callers in `api`, `scheduler` and `cmd/strait`, this README, `docs/architecture/run-lifecycle.md`, and
`specs/triggers` when the key rule changes.
