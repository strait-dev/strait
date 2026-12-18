# Row lock order

A model of the row locks of the writers that can hold several runs at once: the set moves, the
reaper's batch with its silence fence, the heartbeat batch, the heartbeat of one run and a single
move, the end of a child that a parent awaits, and the spawn of a child. A second configuration puts
the writers of pipeline runs beside them, for the time when both live in `runs`.

## Promise

No two of them can wait for each other. Every writer takes the counters of the parents that await
a child it ends, then `runs` rows in id order (the runs it moves and those parents together), and
then `run_attempts` rows in run id order.

With pipeline runs in the same table, the whole order is:

1. Rows of `runs` of kind `pipeline`: a child before its parent, and runs of one depth by id.
2. The counters of awaiting parents, then the other rows of `runs`, by id.
3. `run_attempts` by run id, then waits, then `pipeline_step_runs` and their tables.

A timer that is due is taken first, by the timer driver, so no other writer touches the timer of a
run it ends.

## Run it

From `apps/strait`:

```sh
npx everystate specs/lockorder/LockOrder.tla                                                       # passes
npx everystate -config specs/lockorder/LockOrderBrokenBeat.cfg specs/lockorder/LockOrder.tla      # must deadlock
npx everystate -config specs/lockorder/LockOrderBrokenLone.cfg specs/lockorder/LockOrder.tla      # must deadlock
npx everystate -config specs/lockorder/LockOrderBrokenChildEnd.cfg specs/lockorder/LockOrder.tla  # must deadlock
npx everystate -config specs/lockorder/LockOrderCancel.cfg specs/lockorder/LockOrder.tla          # passes
npx everystate -config specs/lockorder/LockOrderBrokenCancel.cfg specs/lockorder/LockOrder.tla    # must deadlock
npx everystate -config specs/lockorder/LockOrderPipelines.cfg specs/lockorder/LockOrder.tla       # passes, 286,080 states
```

## What each actor stands for

| Actor | Code |
|---|---|
| `set` | `moveRunsSQL` (`internal/store/run_moves.go`): `candidates` locks the runs by id, `attempt_locks` their open attempts by run id, and only then does anything write. `Queries.MoveRuns` and the bulk cancels are built on it. `release_late_claims` then locks the open attempts a claim wrote while the statement waited for a run lock, by run id, under the run locks the statement already holds; no other writer takes an attempt lock without its run, so the second round adds no order the model lacks. |
| `silent` | the silence fence of `Queries.MoveRuns` (`internal/store/run_move_batch.go`) and of the single move (`moveRun`): the run first, then the attempt whose heartbeat the move compares. |
| `beat` | `Queries.BatchUpdateHeartbeat` (`internal/store/run_moves.go`) with more than one run. |
| `lone` | `beatRuns` with one run: a plain update of its open attempt (`runHeartbeatOneSQL`), which holds that one row and waits for no other. |
| none | `Queries.RecordCallsSent` (`internal/store/run_charge.go`) locks several open attempts, by run id, and with `NOWAIT`: it never waits for a lock, so it cannot be part of a cycle and has no actor. |
| `cancel` | the cancel of job runs with the runs below them, in one transaction (`StepCallback.cancelJobRuns`, `internal/pipelines/job_cancel.go`): with the guard `store.Queries.LockRunTreesScoped` takes the counters of the awaiting parents, then every unfinished run of the tree and those parents by id, then their open attempts, before the first move. The end of a pipeline run takes the job runs of its steps with the runs below them the same way (`lockStepTrees`, `internal/pipelines/end_run.go`), after the pipeline rows; without it the move of the runs and that of the runs below them take their locks in turn. |
| `single` | `moveRun` of a run no parent awaits: the run it updates, then the attempt its effects close, or the one a claim opened while it waited for the run. |
| `ends` | the statement that ends a child its parent awaits (`runChildEndEffect`, `end_awaited_child`): with the guard, `runChildEndCounters` takes the parent's counter, then the child, then the parent in the function, then the child's attempt; without it the child, then the counter and the parent inside the function. |
| `spawn` | `store.CountChildRunsForUpdate`: the counter of the parent, then the parent. |
| `trigger` | a trigger of a child of a run (`api.insertChildRun` under `runs.Admission.Guard`): the project's admission lock, then the counter of the parent and the parent. |
| `childstart` | the timer batch that starts the child of a workflow invoke (`workflows.fireWaitTimers`): `store.LockProjectsAdmission` for the projects of its invokes, then `LockWorkflowRuns` and `StartWorkflowChild` on the parents. |

## What the guards are for

| Constant | Without the guard | Configuration |
|---|---|---|
| `SetOrdersAttempts` | the effects close attempts in whatever order the plan reads them | `LockOrderBroken.cfg` |
| `SilenceLocksRunFirst` | the reaper holds an attempt and waits for its run, which a completion holds | `LockOrderBrokenSilence.cfg` |
| `BeatOrdered` | the heartbeat batch takes attempts in plan order | `LockOrderBrokenBeat.cfg` |
| `LoneBeatHoldsOne` | the statement that takes no explicit lock is used for two runs, whose update takes attempts in plan order | `LockOrderBrokenLone.cfg` |
| `EndLocksParentFirst` | the end of a child holds the child and waits for its parent, which a bulk move of both holds while it waits for the child (RUNS-269) | `LockOrderBrokenChildEnd.cfg` |
| `CancelLocksTreeFirst` | the cancel has moved the parent and waits for its counter, which the end of a child holds while it waits for the parent (RUNS-480) | `LockOrderBrokenCancel.cfg` |
| `ChildStartAdmitsFirst` | the timer batch holds the parent of an invoke and waits for the admission lock, which a trigger of a child of that parent holds while it waits for the parent (found by J2) | `LockOrderBrokenChildStart.cfg` |

## The writers of pipeline runs

`Pipe1` is a pipeline run and `Pipe2` the nested run one of its steps started, so a lock by id and a
lock child first disagree: the parent has the lower id.

| Actor | Code |
|---|---|
| `step` | the end of a job run and of its step in one transaction. Today these are two: `StepCallback.OnJobRunTerminal` (`internal/pipelines/callback.go`) locks the pipeline run (`Queries.LockPipelineStepByJobRunID`) after the job run is done, and takes no job row. |
| `nested` | a step fails `Pipe2`, whose open job runs are canceled, and the step of `Pipe1` hears of it (`failPipelineAndCancel`, `propagateToParent`). |
| `tree` | `StepCallback.EndRuns` (`internal/pipelines/end_run.go`) of a run with the runs below it, over `Queries.LockPipelineRunTreesScoped`. A bulk cancel of job runs takes the same rows in the same order (`LockPipelineRunsOfBulkCancelScoped`). |
| `driver` | `TimerDriver.FireDue` (`internal/pipelines/timers.go`): `Queries.TakeDueTimers`, then `LockPipelineRunsOfTimers`, then the end of the tree. |
| `delete` | retention and the delete of a project, over finished pipeline runs and their steps. Finished job runs are locked by nobody who waits. |
| `event` | `TimerDriver.matchEvents` (`internal/pipelines/waits.go`), over `Queries.ReceiveEvents`: the pipeline run, then the wait, then the step. |

| Constant | Without the guard | Configuration |
|---|---|---|
| `PipelineRowsFirst` | the end of a step holds its job run and waits for the pipeline run, which a cancel holds | `LockOrderBrokenPipelineLast.cfg` |
| `ChildPipelineFirst` | a cancel takes the parent first, because its id is lower, and the end of the nested run holds the child | `LockOrderBrokenPipelinesById.cfg` |
| `NestedLocksParentFirst` | the end of a nested run holds job runs while it waits for the run above it | `LockOrderBrokenNestedEnd.cfg` |
| `TreeMovesOnce` | a cancel of a tree moves the job runs of one pipeline run after the other, so not by id, beside a set move of both | `LockOrderBrokenTreeInParts.cfg` |
| `EventLocksRunFirst` | an event holds the wait and waits for the pipeline run | `LockOrderBrokenEventFirst.cfg` |
| `EndLeavesTimer` | a cancel holds the run and deletes its timeout timer, which the driver holds | `LockOrderBrokenEndDeletesTimer.cfg` |

Where the code has to follow the model:

- `NestedLocksParentFirst`: today the failed end of a nested run takes its parent last, which is safe
  only because it moves no job run. A transaction that does both takes the run above before the job runs.
- `TreeMovesOnce`: `closeRun` (`internal/pipelines/end_run.go`) cancels the job runs of each pipeline
  run in a statement of its own. Postgres breaks the deadlock this allows and `Queries.RunInTx` runs
  the transaction again, so nothing is lost, but one set over the tree has no deadlock to break.
- `EndLeavesTimer`: a run that ended leaves its `pipeline_timeout` timer, as today. It comes due
  and finds nothing to do.

## A parent and its child run

The parent is older than its child, which is the case that deadlocked: a bulk move of both takes
the parent first, the end of the child takes the child first. `runChildEndCounters`
(`internal/store/run_child_end_locks.go`) reads the ids the statement moves without locking them,
finds the parents that wait for one of those children and locks their counters first. The end of
one child holds nothing else, so every statement that moves a child with its parent meets it at
the counter. A set move (`runChildEndLocks`) also locks the rows it moves and those parents in one
`ORDER BY id` step before its candidates: another set move that holds the parent and a run this one
holds would otherwise wait for it, as the function takes the parent last. The gate is a condition
that names no column, so Postgres evaluates it before it reads the rows it guards. A set move does
this in its one statement; the single move takes only the counter. A statement that ends no awaited
child finds no parent and locks as before. The promotion and pause moves, which end nothing, skip the step. A transaction that locks
a run itself before it ends a child keeps its own order: the model covers statements, and of the
transactions that wrap them only `cancel`.

The cancel of a tree may still take a lock out of order in two cases: a run spawned after the lock of the tree
was taken, and a cancel by filter, which does not know its runs before it moves them. Postgres breaks a deadlock
this allows and `Queries.RunInTx` runs the transaction again. The cancel of a workflow run, a run timeout and a
cron overlap also end a run and then the runs below it, without the first lock, and rely on the same retry.

The heartbeat statement (`runHeartbeatSQL`) keeps `BeatOrdered` by locking its attempts
`ORDER BY a.run_id` in a materialized step and updating what that step returns. That lock is a
write-ahead log record for each attempt on top of the update. A plain update cannot be given the
order, because the plan decides which row it takes first, so only a statement that writes one
attempt (`beatRuns` with one id) skips the lock. An attempt of a workflow call whose lease was renewed
less than a third of it ago fails the condition of the statement and is neither locked nor written;
the attempts left are still locked in run id order, so the order holds.

## The writers of workflow runs

Each takes the order the model already checks, so each stands for an actor that is there and adds no new one:

| Writer | Locks | Actor |
|---|---|---|
| the save of steps (`store.Queries.SaveWorkflowSteps`, `workflowSaveSQL`) | the open attempts of the round, `ORDER BY a.run_id`, then step rows of those runs; never a run | `beat` |
| the end of a call (`store.Queries.EndWorkflowCall`, `lockWorkflowCall`) | the run, then, while its claim holds the run, its open attempt (`workflowCallLockSQL`), both before the move | `single` |
| the pause request (`store.Queries.RequestWorkflowPause`) | the run, then its attempt | `single` |
| the end with version_gone (`applyWorkflowVersionGone`) | inside the end of the call: the run, then its attempt, then a share lock of its workflow row (`lockWorkflowVersionGonePolicy`) | `single` |
| the release of held runs (`store.Queries.ReleaseHeldWorkflowRuns`) | the paused runs of a version by id (`workflowHeldRunsSQL`), then the attempt of each, in id order | `set` |

The workflow row the end with version_gone locks last is a row no actor of the model takes: a registration
(`store.Queries.RegisterWorkflows`) locks its workflow rows `FOR NO KEY UPDATE` and no run or attempt in its transaction, and
releases held runs only after it committed, so the end, which waits for the workflow while it holds the run, and the
registration never wait for each other in a cycle.

A save holds attempts only, and every writer that holds an attempt and waits takes attempts in run id order, so a
save can wait behind a move but never in a cycle with one. The fix of the end race in
[workflowall-tools](../workflowall-tools/README.md) (`workflowCallLockSQL` locks the attempt after the run) keeps the
order of `single`. `workflow_run_steps` is partitioned and has no foreign key to `runs`, so an insert takes no lock
on a run.

## Left out

Rows no two writers share, such as the timeline and outbox inserts. Endpoint circuit rows are
written in key order by the batch.
