# Runs held on job dependencies

## Promise

A run created while its job dependencies are unmet waits, never started, and is queued once they
are met, whoever ended the dependency, in whatever order the trigger and the end commit, and
wherever a process stopped. No run is queued while a dependency is unmet.

The code does not keep the first promise. `DepWait.cfg` passes only where the trigger is one
transaction, no process dies between a commit and its release pass, and the list covers every held
run. Each of the three findings below breaks one of those.

## What each action stands for

| Action | Code |
|---|---|
| `TriggerRead` | `triggerDependenciesSatisfied`, `AreJobDependenciesSatisfied`, `internal/api/trigger_immediate.go`, `internal/store/job_dependencies.go`: a plain read in the guard transaction |
| `TriggerWrite` | `Triggerer.Trigger`, `createWaiting`, `internal/runs/trigger.go`: the run is stored `waiting`, or queued when the gate said met |
| `DepEnds` | the dependency's run reaches a final state: the executor, the reaper or the SDK handlers commit it |
| `Crash` | the process dies after that commit and before `OnJobRunTerminal` |
| `ReleaseList` | `tryReleaseDependencyRuns`, `ListDependentsByDependencyJob`, `ListWaitingRunsByJobIDs` (oldest first, limit 1000), `internal/workflow/callback.go`, `internal/store/job_dependencies.go` |
| `ReleaseWrite` | `AreJobDependenciesSatisfied` again, then `UpdateRunStatus(waiting, queued)` |
| `SweepHeld` | not in the code: the repair `DepWaitFixed.cfg` asks for |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/depwait
everystate DepWait.tla                                              # exit 0
everystate -config DepWaitBroken.cfg DepWait.tla                    # exit 12, NeverQueuedEarly
everystate -config DepWaitFindingTriggerRace.cfg DepWait.tla        # exit 13, HeldRunsRelease
everystate -config DepWaitFindingCrash.cfg DepWait.tla              # exit 13, HeldRunsRelease
everystate -config DepWaitFindingListLimit.cfg DepWait.tla          # exit 13, HeldRunsRelease
everystate -config DepWaitFixed.cfg DepWait.tla                     # exit 0
```

## Findings

All three leave a run `waiting` after its dependency ended. Only the run's own deadline
(`runs.deadline_at`, from the job's run timeout) ends it then; the start deadline `expires_at` reaps
only `scheduled` and `queued` runs, so a held run of a job with no run timeout waits for ever.

1. **Missed wake.** A trigger reads the gate and sees the dependency unmet. The dependency ends,
   and its release pass lists the held runs: the new run is not stored yet. The trigger then
   inserts the run `waiting`. Nothing lists it again. The window is the gate's transaction, which
   spans the admission checks.
2. **Crash.** The executor commits the dependency's final state and the process dies before the
   post-commit `OnJobRunTerminal`. `reapOrphanedStepRuns` repairs workflow step runs only; nothing
   repairs runs held on dependencies.
3. **Short list.** The pass lists the oldest 1000 held runs of the dependent jobs, whatever
   dependency key each one waits on, and checks each. More than 1000 older runs that wait on a
   dependency that has not ended hide a newer run whose dependency did.

`DepWaitFixed.cfg` adds a loop that queues every held run whose dependencies are met, and holds
against all three together. A loop that pages the held runs by `(created_at, id)` and calls
`AreJobDependenciesSatisfied` is enough; it also covers a missed wake whose cause nobody listed.

## Bounds and limits

Two dependent runs, each on a dependency of its own; a list limit of 1 or 2; at most one crash.
The condition (`completed`, `failed`, `any`) and the dependency key matching are folded into "the
dependency of this run ended". The ordering of the run's own rows (`started_at IS NULL`, no
`next_retry_at`) that keeps the pass off event waits and snoozed runs is a guard in
[runs](../runs/README.md) (`waitKind`).
