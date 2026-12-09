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
  `ResumeWorkflowRun` are a person's decisions; `ReopenSteps` is the retry and replay routes: it
  takes a failed or timed out run back to running and the named job steps back to pending, and
  refuses (`domain.ErrReopenRefused`) a run that completed, was canceled or compensated, a wait
  step, a running step, a step with an unfinished dependency and a step whose dependents already
  ran. `ReconcileWorkflowRun` repairs a run that stopped moving.
- `TimerDriver.Run` fires the `timers` table until its context ends. It also retries step
  transitions that failed.
- `StepCallback.ListenForJobDependencies` keeps the job dependents cache current. Without it, and
  without `WithJobDependentsCache`, every finished run looks its dependents up. Callbacks of one
  process share the cache with `ShareJobDependentsCache`, so one listener serves them all.

Facts a caller must know:

- `OnJobRunsTerminal` is the batched hand-off of the reaper: the runs a stale or expiry pass ended, with
  their claims in the context. It calls `OnJobRunTerminal` for each run, so both paths move a step the
  same way, and it joins the failures instead of stopping at the first.
- `OnJobRunTerminal` is safe to repeat. When it returns an error the transition wrote nothing: the
  step is still `running`, a `step_advance` timer retries it, and the caller need not.
- `TimerDriver` and `ListenForJobDependencies` need a PostgreSQL URL that does not go through a
  transaction-mode pooler.
- The queue given to the engine creates job runs inside the step's transaction when it implements
  `EnqueueInTx` and `EnqueueThrottledBatchInTx`; `queue.PgQueQueue` does.

## Hides

How a finished step is counted toward its dependents, which statements share a transaction, the
snapshot cache, the order locks are taken in, the retry backoff, and the timer leader election.

## Seams

- `CallbackStore` and `EngineStore`: `store.Queries` in production, mock stores in unit tests. A
  store with `RunInTx` gets one transaction per transition; a mock makes each write on its own.
- `EngineQueue`: `queue.PgQueQueue` and a mock.

## Edges

Imports `cache`, `crashpoint`, `domain`, `queue`, `store`, `telemetry`. Imported by `api` and
`cmd/strait`.

## Data

Owns the pipeline tables (`workflows`, `workflow_versions`, `workflow_version_steps`,
`workflow_snapshots`, `workflow_runs`, `workflow_step_runs`, `workflow_step_approvals`,
`workflow_step_decisions`), `timers` and `workflow_dead_letters`. Writes `runs` through the queue, and `event_triggers` for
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
   together. A single step starts in the statement that creates its job run
   (`store.StepStartWrite`), so a chain costs one statement less per step.
   The runs take a project rate limit lease (`queue.WithTxEnd`), credited at commit and returned on
   rollback, so the project's `project_rate_limits` row is locked once per lease and not once per
   step end. A step end tops the lease of its projects up before it begins (`prepareLeases`, with no
   transaction held), so its transaction spends tokens from memory and does not hold the row until its
   commit.
5. Close the pipeline run when no step is open.
6. Commit, then run what must not happen for a transaction that rolled back: metrics,
   notifications, audit entries, step decisions, hooks, and releasing waiting job runs.

Step ends that arrive together are recorded together (`handoff_group.go`). Every end takes the lock
of its run, so the ends of one run queue; the caller that finds none recording leads: it records
every end waiting in one transaction (one lock, one `ResolveStepRuns`, one batch of starts, one
commit) and hands the next group to the first caller that waits. A group that fails is not
failed for its members: each records its end alone, as it would without a group, and gets its own
error. Callers wait for their group and do not honor their own cancellation while they do.
`WithHandoffGroups` turns it on, and it needs a store with `LockWorkflowStepsByJobRunIDs`.

A step ending is also what an event does to the wait of a step. `StepCallback.ReceiveEvents`
(`callback_event_batch.go`) resumes the waits of many steps in transitions of at most 500: one
statement locks the pipeline runs in id order, one marks the waits received and completes their
steps (`store.ReceiveEventsAndCompleteSteps`), and the transition then counts those steps, starts
what became ready in one enqueue and, for the runs that have nothing left, completes them with one
statement per project (`completeFinishedRuns`). The round trips of a transition do not depend on the
waits in it. A transition commits whole or not at all: a kill or a refused admission leaves its waits
waiting, and a bucket that holds fewer tokens than the transition needs halves it until it fits, so
a send admits what the bucket holds and no more.

Timers (`timers.go`): one process holds the leader lock. It takes the due rows in batches, and the
same transaction deletes them, applies their effects and advances the pipeline runs they settle.
It then sleeps until the next due time, at most a second, or until the node that committed a
timer due sooner wakes it through [wake](../wake/README.md). A batch that
fails is fired one timer at a time.

Retries (`retry.go`): a transition that rolls back outside the driver records a `step_advance`
timer for its step. A timer that fails waits 1s, doubling to 5 minutes. When the tenth retry fails,
the row moves to `workflow_dead_letters`, counts in `strait_workflow_dead_letters_total`, and stays
until `POST /v1/workflow-dead-letters/{id}/replay` makes it a due timer again. A project over its
enqueue rate limit waits without using a retry.

A pipeline definition is read from the run's snapshot, which never changes, and cached by project
and snapshot id (`definition.go`).

## Invariants and gotchas

- Every transition takes the run's row lock before it reads the step it ends. Two parents that
  finish together are serialized there, so their dependent starts once.
- Anything that writes a run's steps, approvals or waits and then advances it locks the run row
  first. The timer driver locks every run its batch touches before applying an effect.
- The engine, the callback and the timer driver write a workflow run, its step runs and its job
  runs through the `Scoped` store methods, with the project of the run. A run without a project
  fails the write, and a row of another project is never reached, whichever scope the loop that
  called them runs under (`scoped_writes.go`).
- The reads follow the same rule. A read by an id that arrives before the project is known (a run
  or step run id from a callback, a timer, or a dependency NOTIFY) stays unscoped, and it names
  the project; every read after it goes through the `Scoped` method with that project, so a row of
  another project is "not found". `store/engine_read_scope_test.go` lists each unscoped read the
  engine, worker, scheduler and gRPC server still call, with a reason, and fails on a new one.
- `ReceiveEvents` takes the waits it is given and skips a wait that has closed, whose step or
  pipeline run has finished, or whose step waits for an approval: an event does not pass an
  approval. Skipped waits are not in the result, and the others are received.
- A step is started only from `pending` or `waiting` with no `started_at`. A start that finds the
  step started fails the whole transaction.
- A statement that fails inside a transaction aborts it. Anything that may fail without failing the
  transition goes through `after`, or through a savepoint (`attempt`).
- `RunInTx` runs its function again after a serialization failure or a deadlock, so the function
  resets whatever it collects.
- A transaction uses one connection. One that waited for a second would stall the pool while it
  holds rows the other connections wait for. `runTransaction` therefore rolls back on a queue
  route this process has not created, creates it, and runs again.
- The repair sweep in the scheduler is a backstop for processes that died and rows changed outside
  a transition: it reports job runs still unreported 10 s after they ended, and gives other stalled
  steps a `step_advance` timer after 30 s. A kill inside a transition undoes all of it, so this is
  how such a step finishes.
- The statement that ends the job run of a step (`store.RunMoveEffects`, `runStepAdvanceEffect`) also
  gives the step a `step_advance` timer due `StepAdvanceGrace` (5 s) later, and the transition that
  moves the step deletes it (`ResolveStepRuns`). A process killed between the run's end and the
  transition leaves the timer, so the next timer leader moves the step without waiting for the
  sweep. Runs outside a pipeline write nothing.
- A step with a `step_advance` timer or dead letter belongs to that row. The sweep leaves it alone,
  so the retry count is not reset behind the driver's back.
- A timer's effect and the transition it causes share a transaction, so a sleep or a run timeout
  whose pipeline cannot advance is retried with it and ends as a dead letter with its effect not
  applied. The replay applies both.
- A wait records its environment when it is created: `waitEnvironment` for the approval, event
  and sleep waits of a step, and the run's own environment for a wait made through the SDK. An
  `event_emit_key` step wakes a wait only when the environment of its workflow equals the one
  recorded on the wait (`emitReachesWait`). A workflow has none of its own: it is in the
  environment of the jobs it can run, listed by `Queries.ListWorkflowEnvironmentIDs`. A workflow
  whose jobs span environments, or that runs no job, is in none, and a wait in none is woken only
  by a step in none. A failed lookup of the emitter leaves the wait waiting for its own timeout and
  logs why; it never widens the match. The model is `specs/steptransition`.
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
