# Release of a run held on job dependencies

## Promise

A finished dependency queues only a run that has never started. It never resumes a run that
started and then waits for something else.

## What each action stands for

| Action | Code |
|---|---|
| `List` | `store.ListWaitingRunsByJobIDs` |
| `Queue` | the move in `pipelines.StepCallback.tryReleaseDependencyRuns`, fenced by `store.WithRunNeverStarted` |
| `Start`, `Wait` | a claim of the run and an event wait opened by the job |

The model extends `RunFSM` (the symlink to `specs/common/RunFSM.tla`) and checks `RunMovesLegal`: the
held run only takes edges of the run state machine.

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/dependency-release
everystate DependencyRelease.tla                                      # exit 0
everystate -config DependencyReleaseBroken.cfg DependencyRelease.tla  # exit 12
```

`DependencyReleaseBroken.cfg` queues whatever is still waiting: one release queues the run, it
starts and opens a wait, and the other release resumes it early.

## Bounds and limits

One held run and two releases. Whether the dependencies are satisfied is not modeled.
