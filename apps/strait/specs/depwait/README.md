# Runs held on job dependencies

## Promise

A run created while its job dependencies are unmet waits, never started, and is queued once they
are met, whoever ended the dependency, in whatever order the trigger and the end commit, and
wherever a process stopped. No run is queued while a dependency is unmet.

The post-commit pass of the pipeline callback does not keep the first promise alone. Three things
defeat it, and the sweep (`DependencyRelease`) repairs each of them: `DepWait.cfg` passes with all
three at once, and the three single-cause configurations pass with the sweep and fail without it.

## What each action stands for

| Action | Code |
|---|---|
| `TriggerRead` | `holdForDependencies`, `AreJobDependenciesSatisfied`, `internal/rest/trigger_immediate.go`, `internal/store/job_dependencies.go`: a plain read in the guard transaction |
| `TriggerWrite` | `Triggerer.Trigger`, `createWaiting`, `internal/runs/trigger.go`: the run is stored `waiting`, or queued when the gate said met |
| `DepEnds` | the dependency's run reaches a final state: the executor, the reaper or the SDK handlers commit it |
| `Crash` | the process dies after that commit and before `OnJobRunTerminal`, or in the middle of a pass or of a sweep |
| `ReleaseList` | `tryReleaseDependencyRuns`, `ListDependentsByDependencyJob`, `ListWaitingRunsByJobIDs` (runs that never started, oldest first, limit 1000), `internal/pipelines/callback.go`, `internal/store/job_dependencies.go`. Two dependencies that end have a pass each, side by side |
| `ReleaseCheck` | `ListRunsWithSatisfiedDependencies`: one statement decides every listed run |
| `ReleaseWrite` | `UpdateRunStatus(waiting, queued)` under `store.WithRunNeverStarted`, one run at a time, for each run the statement named |
| `SweepList` | `DependencyRelease`, `ListHeldRuns`, `internal/scheduler/dependency_release.go`, `internal/store/dependency_held_runs.go`: every held run is paged by `(created_at, id)` with no window, under one leader lock |
| `SweepCheck` | `AreJobDependenciesSatisfied` about one listed run, which may have moved since the list |
| `SweepWrite` | `UpdateRunStatus` from `waiting` to `queued` under `store.WithRunNeverStarted`, before the next check: it holds only while the run is `waiting` and has never started, and a conflict is not an error |
| `Start`, `OpensWait` | a claim of the queued run, and an event wait the job opens: the run is `waiting` again with `started_at` set. Its wake is the event's, so no release may queue it ([dependency-release](../dependency-release/README.md) models the two releases of the callback) |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/depwait
everystate DepWait.tla                                                       # exit 0: the code
everystate -config DepWaitTriggerRace.cfg DepWait.tla                        # exit 0: the sweep alone repairs finding 1
everystate -config DepWaitCrash.cfg DepWait.tla                              # exit 0: the sweep alone repairs finding 2
everystate -config DepWaitListLimit.cfg DepWait.tla                          # exit 0: the sweep alone repairs finding 3
everystate -config DepWaitBroken.cfg DepWait.tla                             # exit 12, NeverQueuedEarly: no dependency check
everystate -config DepWaitBrokenSweepNoCheck.cfg DepWait.tla                 # exit 12, NeverQueuedEarly: the sweep skips the check
everystate -config DepWaitBrokenNoFence.cfg DepWait.tla                      # exit 12, NeverResumedFromAWait: a release without WithRunNeverStarted
everystate -config DepWaitBrokenNoSweepTriggerRace.cfg DepWait.tla           # exit 13, HeldRunsRelease
everystate -config DepWaitBrokenNoSweepCrash.cfg DepWait.tla                 # exit 13, HeldRunsRelease
everystate -config DepWaitBrokenNoSweepListLimit.cfg DepWait.tla             # exit 13, HeldRunsRelease
```

## What the sweep repairs

Each of these left a run `waiting` after its dependency ended, until the sweep. Only the run's own
deadline (`runs.deadline_at`, from the job's run timeout) ended it then; the start deadline
`expires_at` reaps only `scheduled` and `queued` runs, so a held run of a job with no run timeout
waited for ever.

1. **Missed wake.** A trigger reads the gate and sees the dependency unmet. The dependency ends,
   and its release pass lists the held runs: the new run is not stored yet. The trigger then
   inserts the run `waiting`. Nothing lists it again. The window is the gate's transaction, which
   spans the admission checks.
2. **Crash.** The executor commits the dependency's final state and the process dies before the
   post-commit `OnJobRunTerminal`. `reapOrphanedStepRuns` repairs pipeline step runs only.
   `internal/crash/dependency_release_test.go` kills the worker at `worker.after_complete`.
3. **Short list.** The pass lists the oldest 1000 held runs of the dependent jobs, whatever
   dependency key each one waits on, and checks each. More than 1000 older runs that wait on a
   dependency that has not ended hide a newer run whose dependency did.

The sweep runs every 5 seconds in the process that holds the advisory lock `900100070`, under the
lock session liveness of `store.RunWithAdvisoryLock`: a leader whose session died stops within
`LeaderNoticesWithin` and a standby takes the lock. A pass reads at most 5 pages of 200 held runs
from where the last pass stopped, so a backlog of any size is read through in
`backlog / 1000` passes and then again from the start. The partial index `idx_runs_held`
(migration `000063_run_index_state`) keeps a page cheap. A release the sweep makes is logged at
warn level and counted in `strait_scheduler_swept_total{loop="dependency_release",kind="held_run"}`:
a steady count means the callback's pass is losing runs.

## Checked against the code

`TestConform_DepWaitModel` (`internal/pipelines/dependency_wait_conform_integration_test.go`) records the real gate
read, trigger, pass and sweep on PostgreSQL and has the checker say whether `DepWait.cfg` allows it, as
[tracelog](../../internal/testutil/tracelog/README.md) describes:

- a run stored after the pass of its dependency listed, an older run that hides a newer one, and a process that stops
  before the pass or between its check and its write: the sweep queues the run each time;
- a run that the other release queued, and that started and opened a wait, between the check and the write;
- two passes and the sweep at the same time.

The store the test gives the pass lists one run where the code asks for 1000. A recording where a run is queued with its
dependency unmet, or while it waits for something else, must be refused.

## Bounds and limits

Two dependent runs, each on a dependency of its own; a list limit of 1 or 2; at most one crash, of one process that runs
every pass and the sweep; 8,302 distinct states with all three causes.
The condition (`completed`, `failed`, `any`) and the dependency key matching are folded into "the
dependency of this run ended". The ordering of the run's own rows (`started_at IS NULL`, no
`next_retry_at`) that keeps the pass off event waits and snoozed runs is a guard in
[runs](../runs/README.md) (`waitKind`).

The model has the dependency only become met. The code reads the latest final run of the
dependency job with the run's key, so a newer final run of that job can turn a met `completed`
condition unmet before the write. The callback and the gate have the same window; the sweep does
not widen it. The model has one answer for a run, so `ListRunsWithSatisfiedDependencies` has to
decide each run as `AreJobDependenciesSatisfied` does. The leader lock is assumed to be held by someone: the
`leader-failover` and `lock-sessions` models show that a leader exists again after one stops.
