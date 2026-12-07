# workflow

This module runs pipelines: it starts a pipeline run, advances it when a step ends, fires the
time-based waits of runs and pipeline runs, and releases job runs that wait for another job. The
`api` module calls it to trigger and steer pipeline runs; `cmd/strait` wires it to the worker, the
scheduler, and the API.

## Interface

- `WorkflowEngine` starts pipeline runs (`TriggerWorkflow`, `TriggerSubWorkflow`,
  `RetryWorkflowRun`).
- `StepCallback` advances them. `OnJobRunTerminal`, `OnEventReceived`, `OnStepCompleted` and
  `OnStepFailed` report that something ended; `ApproveStep`, `SkipStep`, `ForceCompleteStep` and
  `ResumeWorkflowRun` are a person's decisions; `ReconcileWorkflowRun` repairs a run that stopped
  moving.
- `TimerDriver.Run` fires the `timers` table until its context ends.
- `StepCallback.ListenForJobDependencies` keeps the job dependents cache current. Without it, and
  without `WithJobDependentsCache`, every finished run looks its dependents up. Callbacks of one
  process share the cache with `ShareJobDependentsCache`, so one listener serves them all.

Facts a caller must know:

- `OnJobRunTerminal` is safe to repeat. When it returns an error nothing was written, so the step
  is still `running` and the same report can be made again.
- `TimerDriver` and `ListenForJobDependencies` need a PostgreSQL URL that does not go through a
  transaction-mode pooler.
- The queue given to the engine creates job runs inside the step's transaction when it implements
  `EnqueueInTx` and `EnqueueThrottledBatchInTx`; `queue.PgQueQueue` does.

## Hides

How a finished step is counted toward its dependents, which statements share a transaction, the
snapshot cache, the order locks are taken in, and the timer leader election.

## Seams

- `CallbackStore` and `EngineStore`: `store.Queries` in production, mock stores in unit tests. A
  store with `RunInTx` gets one transaction per transition; a mock makes each write on its own.
- `EngineQueue`: `queue.PgQueQueue` and a mock.

## Edges

Imports `cache`, `clickhouse`, `domain`, `queue`, `store`, `telemetry`. Imported by `api` and
`cmd/strait`.

## Data

Owns the pipeline tables (`workflows`, `workflow_versions`, `workflow_version_steps`,
`workflow_snapshots`, `workflow_runs`, `workflow_step_runs`, `workflow_step_approvals`,
`workflow_step_decisions`) and `timers`. Writes `runs` through the queue, and `event_triggers` for
waits. Reads `job_dependencies`.

`workflow_step_runs.deps_completed` is the number of dependencies counted so far.
`workflow_step_runs.advanced` says this step has been counted; it is what makes counting happen
once.

## How it works

A step transition is one transaction (`transition.go`, `advance.go`):

1. Lock the pipeline run row.
2. One statement records the step's end, raises the counts of its dependents and returns which
   are ready (`store.ResolveStepRuns`).
3. Apply the step's `on_failure` policy.
4. Start the ready steps the run's limits and conditions allow. Plain job steps are enqueued
   together.
5. Close the pipeline run when no step is open.
6. Commit, then run what must not happen for a transaction that rolled back: metrics,
   notifications, audit entries, step decisions, hooks, and releasing waiting job runs.

Timers (`timers.go`): one process holds the leader lock. It takes the due rows in batches, and the
same transaction deletes them, applies their effects and advances the pipeline runs they settle.
It then sleeps until the next due time, or until an insert of a sooner timer wakes it. A batch that
fails is fired one timer at a time, and the one that fails waits 1s, doubling to 5 minutes.

A pipeline definition is read from the run's snapshot, which never changes, and cached by project
and snapshot id (`definition.go`).

## Invariants and gotchas

- Every transition takes the run's row lock before it reads the step it ends. Two parents that
  finish together are serialized there, so their dependent starts once.
- A step is started only from `pending` or `waiting` with no `started_at`. A start that finds the
  step started fails the whole transaction.
- A statement that fails inside a transaction aborts it. Anything that may fail without failing the
  transition goes through `after`, or through a savepoint (`attempt`).
- `RunInTx` runs its function again after a serialization failure or a deadlock, so the function
  resets whatever it collects.
- The repair sweep in the scheduler (`ReconcileWorkflowRun`) is a backstop for runs changed
  outside a transition. Nothing depends on it to make progress.
- The job dependents cache holds only the answer "nothing depends on this job". A new dependency
  notifies every process, which then releases what waits for that job, so a run answered from the
  cache while the notification was on its way is not left behind.

## Testing

Unit tests use mock stores and check decisions: policies, limits, conditions, payloads.
Integration tests (`-tags integration`) run against Postgres and check atomicity, concurrency and
timers. The TLA+ model of transitions and timers is in `specs/steptransition`. Scenario IDs use the
`PIPE`, `APPR`, `RUNS` and `DUR` prefixes.

## Changing it

A change to what a transition writes, or when, changes `specs/steptransition` with it. A change to
the `StepCallback` methods changes the `api` interface and `cmd/strait`.
