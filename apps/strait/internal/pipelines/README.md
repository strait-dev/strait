# pipelines

This module runs pipelines: it starts a pipeline run, advances it when a step ends, fires the time-based
waits of runs and pipeline runs, and releases job runs that wait for another job. The `api` module calls it
to trigger and steer pipeline runs; `cmd/strait` wires it to the worker, the scheduler and the API. A step
transition is one transaction, and the durable state of every wait is a row in `timers`, so a process that
dies between two statements loses nothing a timer or a sweep cannot finish.

## Interface

- `PipelineEngine` starts pipeline runs (`TriggerPipeline`, `TriggerSubPipeline`, `RetryPipelineRun`,
  `RetryPipelineStep`, `ReplayPipelineSteps`), and each of them refuses with `ErrProjectNotRunnable` a project that does not exist, was deleted or is
  suspended.
- `StepCallback` advances them. `OnJobRunTerminal`, `OnEventReceived`, `OnStepCompleted` and `OnStepFailed`
  report that something ended; `SkipStep`, `ForceCompleteStep` and `ResumePipelineRun` are a
  person's decisions, and the first two return a `StepRefusedError` for what the step does not allow, so that any other error is a failure; `UndoPipelineRun` starts the undo of a run on request;
  `ReconcilePipelineRun` repairs a run that stopped moving.
  `ReceiveEvents` resumes the waits of many steps for one event send.
- The step graph (`dag.go`) is the one reader of `depends_on` order: `ValidateDAG` checks a definition
  with `domain.CheckStepGraph`, which `api` and `bundle` use too, `PlanOrder` lists the refs as the engine starts them one
  at a time (smallest ready ref first), `DependencyOrder` orders positions and ignores unknown dependencies,
  and `Roots` and `Adjacency` describe the shape. The undo does not use `PlanOrder`: it runs the
  definition's own order backwards when every dependency is listed first, and a breadth-first order otherwise.
- A condition compares numbers by value at any size (`compareNumbers`, `number.go`), also inside lists, and
  everything else by its text. The compare never expands a number, so `1e999999999` costs its eleven bytes.
  `internal/eventfilter` has the same file: change both.
- A trigger is one transaction: one statement writes the run, its steps, its event and its timer, and the
  first steps start before the commit. A trigger that fails leaves no run.
- A step starts the same way whether a trigger, a retry, a resume or a finished dependency makes it ready:
  by ref, held back by the run's parallel limit, its concurrency key and its resource class, and skipped by
  a false condition. A child run that ends while the transition is still starting its parent's steps ends
  after them. A retry that has no step left to run, because every step of the original completed, ends
  completed in the transaction that creates it.
- **A step that cannot start fails** (`unstartable.go`). An error of the definition or the data (an event key that
  renders empty, a child pipeline that is disabled, gone or nested too deep, a condition with no answer) is an
  `unstartableError`: the step fails with its text, its `on_failure` policy applies, and what readied it stays. A
  trigger whose first step cannot start makes the run. Any other error, such as one of the database,
  rolls the transition back, and it is tried again. Whoever returns an `unstartableError` has written
  nothing but the status of the step.
- A step whose child pipeline is at `max_concurrent_runs`, or whose project is suspended, waits. Its `step_advance`
  timer asks again every 10 s (`childStartRetry`) and uses no retry.
- **A run that is canceled, fails or times out** cancels the runs its steps started by themselves, however far below
  and also below a step that had finished (`cancelBelowSteps`, model `specs/cancel-tree`). It locks the job runs of
  its steps with all runs below them first (`lockStepTrees`). A run of another project is left alone.
- A wait that times out ends its job run, and cancels the runs below that run in the same transaction, as a run timeout
  does. When one of them cannot be canceled, the timer tries all of it again.
- **A final run never moves.** A retry of a run, a retry of a step and a replay make a new run that names the
  old one in `retry_of_run_id` and takes over the results of the completed steps (`engine_retry.go`).
  `domain.ErrRetryRefused` is the refusal.
- **The undo** (`undo.go`, model `specs/undo`) is `undo_state` beside the status of a final run. Every end of a
  run calls `beginUndoAtEnd`: a canceled run is undone, a failed or timed out one when its pipeline has
  `undo_on_failure`. The `undo` timer of the run makes every move, one transaction each: it waits until no
  worker has a step, saves the plan (`compensation_runs`), starts the jobs of the steps whose dependents are
  undone, and records their ends. The end of a job only brings the timer forward, so a lost wake costs at most
  `undoWatch`. A run that is being undone still counts as open for retention and project deletion.
- **A retry during an undo is held**: it is stored as running with `waits_for_undo_of` and no `started_at`, and
  the transaction that ends the undo starts it. It runs every step with an undo job again, with all that
  follow them, because the undo may take their work back.
- `EndRuns` ends pipeline runs from outside their steps (a cancel, a recovery policy) as a
  `domain.PipelineRunEnd` says, and the timer of a run timeout ends one the same way (`end_run.go`): the run
  takes the status, its open steps, job runs and event waits are canceled, the child runs below it are
  canceled the same way, and the pipeline run waiting for it as a step hears of it, all in one transaction.
  A child run that already ended is left alone; the undo of the parent starts its undo.
- `CancelJobRun`, `CancelJobRuns` and `CancelJobRunsByFilter` cancel job runs for the cancel routes. The same
  transaction cancels every unfinished run of the project below those it canceled
  (`store.CancelDescendantsOfRunsScoped`) and moves the pipeline steps they executed (`job_cancel.go`). Dependents of the canceled runs'
  jobs are released after the commit. A step that cannot move does not hold the cancel back: the cancel runs
  alone and the `step_advance` timer moves the step.
- A cancel that does not report each job run to `OnJobRunTerminal` calls `ReleaseDependents` with the jobs of
  the runs it canceled: the cancels of job runs with the runs below them, and the end of a pipeline run. The
  timeouts of the timer driver do so too, and the driver hands `ReleaseDependents` to an owner of timers that cancels
  runs (`workflows.ChildCancels`). The sweep `dependency_release` finds what a process that died in between left.
- `RunKind` (`run_kind.go`) is how `runs.Controls` controls pipeline runs, and takes the locks of its bulk requests
  (`runs.BulkLocks`, model `specs/bulk-kinds`). A cancel keeps the reason of the request as the error of the run.
  `PipelineEngine.ReplayPipelineRun` runs every step again, `RetryPipelineRun` keeps the completed ones, and
  `ReplayPipelineSteps` also runs one step and all that follow it. `StepCallback.CancelBelow` ends what a canceled
  run left unfinished below it.
- `OnJobRunsTerminal` is the reaper's batched hand-off: it records the step ends of one project together, up to
  `handoffGroupLimit` in a transaction, on one connection. A group that fails goes through `OnJobRunTerminal`
  run by run, and it joins the failures instead of stopping at the first.
- `TimerDriver.Run` fires the `timers` table until its context ends, and retries failed step transitions.
- `StepCallback.ListenForJobDependencies` keeps the job dependents cache current. Without it, and without
  `WithJobDependentsCache`, every finished run looks its dependents up. Callbacks of one process share the
  cache with `ShareJobDependentsCache`.
- `WithHandoffGroups` turns on group commit of step ends. `cmd/strait` turns it on.
- `SimulatePipeline` (`simulator.go`) plays a run in memory on a clock of its own. It decides with the functions
  the engine uses (the step graph, conditions, parallel limit, failure policies, the undo order), and
  `TestConform_SimulatorAgreesWithTheEngine_PIPE166_PIPE168` holds the two together. A change to one of those rules in
  the engine belongs in the shared function. `SimulationResult.Shared` is the part a share may show.
- `RunTestSuite` (`test_suites.go`) plays each test of a suite on the simulator, with mocks as the answers of
  the steps. Nothing is stored or called, and `MaxSuiteTests` and `MaxSuiteTime` bound it.
- `ExpectedCompletion` tells when a running run should end. The API works it out when somebody reads the run;
  no transition does. `BuildDebugView` puts step runs, decisions and costs together for the debugger.

Facts a caller must know:

- The project workflow policy is checked at trigger time on the effective steps after canary routing and step
  overrides, and again when a run is retried. `SkipStep` on a pending approval can reject it only as an allowed
  approver; `ForceCompleteStep` refuses approval steps.
- `OnJobRunTerminal` is safe to repeat. When it returns an error the transition wrote nothing: the step is
  still `running`, a `step_advance` timer retries it, and the caller need not.
- `TimerDriver` and `ListenForJobDependencies` need a PostgreSQL URL that does not go through a
  transaction-mode pooler (`DATABASE_DIRECT_URL`).
- The queue given to the engine creates job runs inside the step's transaction when it implements
  `EnqueueInTx`, `EnqueueThrottledBatchInTx` and `RequeuePausedJobRunsInTx`; `queue.PgQueQueue` does. A
  resume and a retry are one transaction each, with the job runs they create or requeue in it.

## Hides

How a finished step is counted toward its dependents, which statements share a transaction, the
definition cache, the order locks are taken in, the retry backoff, and the timer leader election.

## Seams

- `CallbackStore` and `EngineStore`: `store.Queries` in production, mock stores in unit tests. Every method
  is required, so a transition cannot silently split a write or skip a limit. A mock's `RunInTx` runs the
  transition with no queries and makes each write on its own.
- `EngineQueue`: `queue.PgQueQueue` and a mock.
- `Values`: `bigvalue.Values` through `WithValues`, and none. Real. Without it every output and payload stays in its row.

## Edges

Imports `cache`, `crashpoint`, `domain`, `fanout`, `queue`, `runs`, `store` and `telemetry`. Imported by `api`
and `cmd/strait`; the scheduler's reaper and repair loops call it through narrow interfaces.

## Data

Owns the pipeline tables (`pipelines`, `pipeline_versions`,
`pipeline_step_runs`, `pipeline_step_decisions`, `pipeline_undo_waits`), `timers` and
`pipeline_dead_letters`, and the rows of `runs` with kind `pipeline`, whose state
changes write their own events. Writes the job rows of `runs` through the queue and `run_waits` and `events` for waits. Reads
`job_dependencies`.

`pipeline_step_runs.deps_completed` is the number of dependencies counted so far and
`pipeline_step_runs.advanced` says this step has been counted, which is what makes counting happen once.

## How it works

A step transition is one transaction (`transition.go`, `advance.go`):

1. Lock the pipeline run row.
2. One statement records the step's end, raises the counts of its dependents and returns which are ready
   (`store.ResolveStepRuns`). It also deletes the step's `step_advance` timer.
3. Apply the `on_failure` policy of a step that failed, or that was canceled with its job run: such a step keeps the
   status `canceled`, and its run goes on or fails as for a failed one.
4. Start the ready steps the run's limits and conditions allow. Plain job steps are enqueued together; a
   single step starts in the statement that creates its job run (`store.StepStartWrite`). The runs spend a
   project rate limit lease (`queue.WithTxEnd`), credited at commit and returned on rollback, so the
   project's bucket row is locked once per lease and not once per step end. A step end tops the lease up
   before it begins (`prepareLeases`, with no transaction held), so the transaction spends tokens from
   memory.
5. Close the pipeline run when no step is open.
6. Commit, then run what must not happen for a transaction that rolled back: metrics, notifications, audit
   entries, step decisions, hooks and releasing waiting job runs.

### Group commit of step ends

Step ends that arrive together are recorded together (`handoff_group.go`). Every end takes the lock of its
run, so the ends of one run queue. The caller that finds none of its project recording leads: it records every
end of the project waiting (up to `handoffGroupLimit`, 64) in one transaction (one lock, one `ResolveStepRuns`,
one batch of starts, one commit) and hands the next group to the first caller that waits. No goroutine is
started. A group that fails is not failed for its members: each records its end alone and gets its own error.

A group never holds others for long. Each project has its own queue. The group records on a context of its own
(`handoffGroupTimeout`, 10 s), not on the leader's. An end that waited 250 ms (`handoffPatience`) is recorded
alone, at most `handoffAloneLimit` (3) of a project at a time, so a project holds at most four connections here,
and no more than it has callers. A caller whose context ends leaves the queue, and its step is tried again by a
`step_advance` timer. Under no load a group is one end. The measured effect is in
[pipeline handoff](../../docs/perf/pipeline-handoff.md).

### Waits and events

A wait of a step or of a job run is a row of `run_waits`. It holds no worker, connection or lock. A sender
stores its event (a row of `events` with the key and what the sender reaches) and an `event_delivery` timer in
one statement, takes no lock and waits for nobody. The timer leader does the rest (`waits.go`), in the
transaction of its batch:

1. `store.NextWaitsOfEvents` waits for the transactions that are opening a wait on the key, reads the next
   open waits the event reaches, at most 500 in a batch (`eventWakeLimit`), moves the event's cursor past them
   and arms the timer again when more are left.
2. It locks the pipeline runs and then the job runs, and reads the waits and their events again. Each wait, the
   longest open first, takes the oldest event that came after its run was created, fits its filter and was not
   used by the run before.
3. `store.ReceiveEvents` ends the waits and completes their steps in one statement. Job runs go back to the
   queue, and pipeline runs advance in one transition. The round trips do not depend on the waits.

A wait that opens looks for a stored event in its own statement (`store.CreateEventTrigger`) and arms an
`event_match` timer if there is one. A timeout takes a stored event before it fails the wait, and a cancel locks
the run first, so the three have one winner. A delivery whose batch failed gives each of its waits an
`event_match` timer, so a run that cannot move does not hold back the others. A step that ends without its
event (an operator skips or completes it, or a failed step before it has `skip_dependents`) closes its wait and
its approval in the same transaction, so the event goes to a step that still waits. The timer of a closed wait
stays and does nothing when it fires: deleting it under the lock of the run could deadlock with the timer leader
(`specs/lockorder`, the rule that a writer leaves the timer of a run it holds). An event that a project rate
limit refuses to admit is tried again by the same timer. Models: `specs/event-wait`, `specs/step-wait-send`.

### Timers

`timers` (`timers.go`): one process holds the leader lock (`store.LeadTimers`, a session with a lease and a
ping). It takes the due rows in batches of 500 (`timerBatchSize`), and the same transaction deletes them,
applies their effects and advances the pipeline runs they settle. It then sleeps until the next due time, at
most `store.TimerIdleInterval` (1 s), or until the node that committed a timer due sooner wakes it through
[wake](../wake/README.md). A batch that fails is fired in halves until the timer that fails stands alone. Kinds (`store.TimerKind`): `sleep`, `event_timeout`,
`run_deadline`, `pipeline_timeout` and `step_advance`. The leader takes only the kinds it
knows, and those of a `TimerOwner` (approvals), which brings its own transaction and whose timers never
become dead letters. So a rollback does not lose the timers of a newer version. A due timer of another kind stays, and once
a minute the leader logs it as an error and records how many there are in `strait_pipeline_unhandled_timers`.

A worker that finds a run timeout itself ends the run and then cancels the runs below it in a second write. The
`run_deadline` timer of a run that is `timed_out` already does that cancel again (`timeOutRuns`), so a failed write or
a process that stopped in between leaves no run going: the timer is tried like any other until it holds.

### Large values

An output over 256 KB (`domain.InlineValueLimit`) is a reference (`output_ref`) to a value in object storage, and so is the
payload of a job run that carries it (`values.go`, models `specs/pipelinerun` and `specs/bigvalue`). The step is an owner of
its value, and takes it in the transaction that ends the step.

**No transaction waits for object storage.** A transition that needs the bytes of a value, or has one to upload, notes it in
its `valueSession` and stops with `errValuesWanted`. The transaction rolls back, the session moves the values, and the
transition runs again from the start with them in hand. A transition with small values never stops and costs no more
statements. A value that was uploaded for a transition that did not commit has no owner, and the sweep deletes it.

- A group of step ends or timers moves no values: an end that needs one leaves the group and is recorded alone.
- A value that cannot be uploaded stays in the row. One that cannot be loaded, because storage does not answer, holds the step
  back: its `step_advance` timer tries again every 30 s (`storageRetryDelay`) without using up its retries.
- The payload of an event, and of a child pipeline run, always carries the whole output.
- A retry whose first run was deleted in the meantime is refused, for its outputs are gone with it.

### Retries and dead letters

A transition that rolls back outside the driver records a `step_advance` timer for its step (`retry.go`). A
timer that fails waits 1 s, doubling to 5 min (`retryBase`, `retryCap`). When the tenth retry fails
(`maxRetries`) the row moves to `pipeline_dead_letters`, counts in `strait_pipeline_dead_letters_total`, and
stays until `POST /v1/pipeline-dead-letters/{id}/replay` makes it a due timer again. A project over its
enqueue rate limit waits without using a retry. A timer's effect and the transition it causes share a
transaction, so a sleep or run timeout whose pipeline cannot advance is retried with it and ends as a dead
letter with its effect not applied; the replay applies both.

A pipeline definition is read from the version the run is pinned to, which the database never lets change,
and cached by project, pipeline and version (`definition.go`). The step overrides of a run are its own and
are applied to that copy.

## Invariants and gotchas

- **The run row lock comes first.** Every transition takes the run's row lock before it reads the step it ends,
  so two parents that finish together are serialised there and their dependent starts once. Anything that
  writes a run's steps, approvals or waits and then advances it locks the run row first, and the timer driver
  locks every run its batch touches before applying an effect.
- **A child run is locked before its parent.** A finishing child holds its own run when it takes its
  parent's, so `EndRuns` and a run timeout lock the runs they end, the child runs below them and every run
  above them in that order (`store.LockPipelineRunTreesScoped`) before they write. A bulk job cancel locks
  the runs of its steps and those above them the same way, before any job run
  (`store.LockPipelineRunsOfJobRunsScoped`), and then the job runs with the runs below them
  (`store.LockRunTreesScoped`). Event batches and the other timers of a batch lock in id order and
  rely on the transaction running again after a deadlock.
- **Writes go through the `...Scoped` store methods** with the project of the run (`scoped_writes.go`). A run
  without a project fails the write, and a row of another project is never reached, whichever scope the
  calling loop runs under. A read by an id that arrives before the project is known (a callback, a timer, a
  dependency NOTIFY) stays unscoped and names the project; every later read goes through the `...Scoped`
  method, so a row of another project is "not found". `store/engine_read_scope_test.go` lists each unscoped
  read still in use and fails on a new one.
- **A new run cannot turn off a step that a condition reads.** A trigger, a retry and a plan apply step overrides
  with `ApplyNewRunOverrides`, which refuses them with `domain.ErrStepOverrideRefused`. A run that exists is read
  with `ApplyStepOverrides`, so it can still be moved and ended whatever its overrides are.
- **A step starts only from `pending` or `waiting` with no `started_at`.** A start that finds the step started
  fails the whole transaction.
- **A failing statement aborts the transaction.** Anything that may fail without failing the transition goes
  through `after` or a savepoint. `RunInTx` runs its function again after a serialisation failure
  or a deadlock, so the function resets whatever it collects.
- **A transaction uses one connection.** One that waited for a second would stall the pool while it holds rows
  the other connections wait for, so `runTransaction` rolls back on a queue route this process has not
  created, creates it, and runs again.
- **A kill inside a transition undoes all of it.** Two backstops finish such a step. The statement that ends a
  step's job run (`store.RunMoveEffects`, `runStepAdvanceEffect`) also gives the step a `step_advance` timer
  due `StepAdvanceGrace` (5 s) later, so the next timer leader moves it. Runs outside a pipeline write
  nothing. The reaper's repair sweep (`ListOrphanedStepRuns`, `ScheduleStepRepairs` in `internal/scheduler`)
  reports job runs still unreported 10 s after they ended and gives other stalled steps a timer after 30 s. A
  step with a timer or dead letter belongs to that row; the sweep leaves it alone.
- **`ReceiveEvents` skips** a wait that has closed, or whose step or run has finished. Skipped waits are not in
  the result.
- **Approvals belong to [approvals](../approvals/README.md)** (`approvals.go`). An approval step and a cost gate ask
  it in the transaction that makes the step wait, and a run that ends, or a step an operator moves on by hand,
  cancels its approval in the same transaction. `StepCallback.ApprovalRuns` is how an answer or an expiry comes
  back: it locks the run, ends the step and starts what follows with the answer, in one commit. An approved cost
  gate does not end its step: `releaseGates` clears the step's start time and the step starts its job in the same
  commit, or like any held step when the run is paused or at a limit. A step whose cost was approved is never
  asked about again (`holdAtCostGate`). Model: `specs/cost-gate`. The Record entries
  go last (`effects`), because the append holds the project's chain until the commit.
- **No step starts in a paused run** (`specs/pipelinepause`). The pause route writes the pipeline run, then
  pauses the queued and running job runs of its steps (`store.MarkJobRunsPausedByPipelineRun`), in one transaction.
  Whatever queues such a job run later locks the pipeline run first and leaves the run alone while it is paused:
  the poller (`store.WakeSnoozedRuns`, `store.ActivateScheduledRuns`) and a budget release
  (`store.LockPipelineOfRun`). `ResumePipelineRun` queues them, except one that a budget still holds. A job run
  that waits for an event or a child run has started, and goes on when that comes.
- **Environment-scoped waits.** A wait records its environment when created: `waitEnvironment` for the
  event and sleep waits of a step, and the run's own environment for a wait made through the SDK. An
  `event_emit_key` step stores its event with the environment of its pipeline (`emitEvent`), and the event
  reaches only waits that recorded the same one. A pipeline has no environment of its own: it is in the environment of the jobs it can
  run (`Queries.ListPipelineEnvironmentIDs`), and one whose jobs span environments, or that runs no job, is in
  none and wakes only waits in none. It never widens the match.
- **The job dependents cache holds only "nothing depends on this job".** A new dependency notifies every
  process, which then releases what waits for that job.

### Failure modes and recovery

- A process killed mid-transition leaves the step `running`; the `step_advance` timer or the repair sweep
  finishes it.
- A transition that cannot succeed (a deleted job, a corrupt definition) retries ten times and becomes a
  pipeline dead letter that an operator replays.
- A timer leader that dies or loses its session lease is replaced by another process; `specs/leader-failover`
  and `specs/lock-sessions` model the lease and the pool.
- A stalled pipeline run (no step moving) is logged, reconciled or failed by the scheduler after `WF_STALL_THRESHOLD`, as `WF_STALL_ACTION` says.

### Tuning

| Variable | Default | Effect |
|---|---|---|
| `WF_STALL_THRESHOLD` | 15 m | Age after which a pipeline run that stopped moving is acted on. |
| `WF_STALL_ACTION` | `reconcile` | What the scheduler does to a stalled run: `log_only`, `reconcile` or `fail_pipeline`. |

The group size (64), the waits woken in a batch (500), the timer batch (500), the retry bounds and `StepAdvanceGrace`
are constants. The most steps one pipeline may have is the `pipeline_steps` usage limit. Handoff latency and
cost per step are in [pipeline handoff](../../docs/perf/pipeline-handoff.md) and the capacity matrix; they are
not copied here.

## Testing

Unit tests use mock stores and check decisions: policies, limits, conditions and payloads. Integration tests
(`-tags integration`) run against Postgres and check atomicity, concurrency and timers. `internal/crash`
kills processes at `crashpoint.PipelineAfterEventsReceived` and around step transitions. Models:
`specs/steptransition` (transitions and timers), `specs/event-wait` (how an event finds its waits), `specs/step-wait-send` (an event sent to a waiting step),
`specs/child-resume`, `specs/spawn-wait`, `specs/wait-lock-order`, `specs/pipelinerun`,
`specs/pipeline-canary`. Scenario IDs use the `PIPE`, `APPR`, `RUNS` and `DUR` prefixes.

## Changing it

A change to what a transition writes, or when, changes `specs/steptransition` with it. A change to the
`StepCallback` methods changes the `api` interface and `cmd/strait`. A new timer kind needs its effect in the
driver, its place in the model, and its row in the docs.

What not to do: do not advance a run without its row lock; do not write a step or run row from a loop that
holds no scope for its project; do not open a second connection inside a transition; do not enqueue a step's
runs without a lease topped up before the transaction begins; and do not fail a whole group for one member's
error.
