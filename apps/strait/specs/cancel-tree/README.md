# Cancel of a run tree

The cancel of one or more runs with every unfinished run below them, while runs spawn and finish and the process
that cancels may stop at any step. Below the named run `p` are its child `c`, the child `g` that `c` spawns during
the cancel, and `f`, a child in another project. Below the named run `q` is `k`. In the pipeline configurations `p`
is a pipeline run, `c` the job run of its step and `g` a run which that job run starts by itself.

## Promises

1. Once a cancel is over, however it ended, no run of the project is left unfinished below a run it canceled. The
   same holds for the end of a pipeline run by a cancel, a failure or a timeout, also below a step that had finished.
2. A run ends canceled only by its own cancel or by that of a run above it. A bulk cancel that names a run which
   had finished leaves the runs below that run alone.
3. A run of another project is never canceled.
4. A run moves only along the table of `internal/domain` (`RunFSM`).

## What each action stands for

| Action | Code |
|---|---|
| `CancelNamed` | the move of the named runs: `store.Queries.UpdateRunStatusScoped` for one run, `store.Queries.BulkCancelRunsScoped` and `store.Queries.BulkCancelByFilterScoped` for many, in `StepCallback.cancelJobRuns` (`internal/pipelines/job_cancel.go`) |
| `CancelNamed` of a pipeline run | `closeRunTrees` (`internal/pipelines/end_run.go`) for a cancel and a timeout, `cancelRemainingSteps` and `cancelRunsBelowSteps` for a failure: the run ends, the job runs of its steps are canceled (`CancelJobRunsByPipelineRunScoped`) and the walk starts at all of them (`cancelBelowSteps`) |
| `Read`, `Take` | one pass of `cancelDescendantsOf` (`internal/store/run_deadline.go`): its snapshot reads the unfinished runs below, then it locks them by id and moves those still unfinished. `Read` that finds none ends the loop |
| `Commit`, `Stop` | the commit of the transaction, or the process, the connection or the client that goes away before it |
| `Spawn` | `Server.createChildRun`, which holds the claim of the parent until it commits, so a run that is canceled or finished spawns nothing |
| `Finish` | any move of a run to a final state |

## Run it

From `apps/strait`:

```sh
scripts/check-specs.sh cancel-tree
```

| Configuration | What is different | Result |
|---|---|---|
| `CancelTree.cfg` | nothing | passes |
| `CancelTreeBroken.cfg` | the walk stops at the direct children | breaks promise 1 |
| `CancelTreeBrokenTwoTransactions.cfg` | the named runs and the runs below them are canceled in separate transactions | a stop in between breaks promise 1 |
| `CancelTreeBrokenFinishedChild.cfg` | the walk does not go on below a finished run | breaks promise 1 |
| `CancelTreeBrokenOneWalk.cfg` | the walk runs once | a run spawned while it waits for the parent breaks promise 1 |
| `CancelTreeBrokenNamedRuns.cfg` | the walk starts at every run the request named | breaks promise 2 |
| `CancelTreePipeline.cfg` | `p` is a pipeline run | passes |
| `CancelTreePipelineBroken.cfg` | the end of a pipeline run stops at the job runs of its steps | breaks promise 1 |
| `CancelTreeBrokenOtherProject.cfg` | the walk does not look at the project | breaks promise 3 |

## Run moves

`RunMovesLegal` checks each move against `specs/common/RunFSM.tla`.

## Bounds and limits

Two requests and six runs, of which one is spawned during the cancel. The locks are the subject of
[lockorder](../lockorder/README.md) (`CancelLocksTreeFirst`). The walk of a run timeout, of a wait timeout, of a cron overlap and of
the cancel of a workflow run is the same one without a project, so it takes `f` as well. The model does not count:
the size of a tree is bounded by `max_child_runs` for each run and `max_lineage_depth` for a chain, and the whole tree
is canceled in one transaction.
