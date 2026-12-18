# The pause of a pipeline run

A model of one step's job run while its pipeline run is paused and resumed, beside the writers that can start
that run or make it ready: the claim, the wake of a delayed run, the release of a budget hold and an approval.

## Promise

- While a pipeline run is paused, no job run of its steps is `running` or `queued` (`NothingStartsPaused`).
- A resume does not release a run that a budget holds (`HoldIsKept`).
- After the resume, a step that is still `paused` has a budget hold that will end (`NothingIsLeftBehind`).

## What each action stands for

| Action | Code |
|---|---|
| `PauseStart`, `PauseCommit` | `handlePausePipelineRun` (`internal/api/pipeline_runs.go`), one transaction: `UpdatePipelineRunStatusScoped`, then `MarkJobRunsPausedByPipelineRun`, which locks the queued and running runs of the steps and reads their state again under the lock |
| `Resume` | `StepCallback.ResumePipelineRun`, over `store.RequeuePausedRuns` |
| `Claim` | `PgQueQueue.claimBatch`. It reads no pipeline run, so the pause has to take the run from it |
| `PutBack` | a retry, or a claimed run whose call cannot be made yet (`worker.Executor.waitRun`) |
| `BudgetHolds` | `usage.Budgets.Admit` at a `hold` budget |
| `ReleaseStart`, `ReleaseCommit` | `store.WakeSnoozedRuns` and `store.ActivateScheduledRuns`, which take the rows of the pipeline runs `FOR SHARE` in their statement; `usage.Budgets.Approve` and `usage.Budgets.ReleaseHeld`, over `store.Queries.LockPipelineOfRun` |

## Run it

From `apps/strait`:

```sh
scripts/check-specs.sh pipelinepause
```

| Configuration | Without the guard | Fails |
|---|---|---|
| `PipelinePause.cfg` | | passes, 26 states |
| `PipelinePauseBroken.cfg` (`PauseTakesQueued`) | the pause moves only the runs that are running, so a queued one starts | `NothingStartsPaused` |
| `PipelinePauseBrokenClaim.cfg` (`PauseTakesClaim`) | a claim takes the run between the read and the write of the pause | `NothingStartsPaused` |
| `PipelinePauseBrokenRelease.cfg` (`ReleaseAsksRun`) | a wake or a budget release does not look at the pipeline run | `NothingStartsPaused` |
| `PipelinePauseBrokenNoLock.cfg` (`ReleaseLocksRun`) | a release reads the pipeline run before the pause and writes after it | `NothingStartsPaused` |
| `PipelinePauseBrokenResume.cfg` (`ResumeKeepsHold`) | the resume queues a run that a budget holds | `HoldIsKept` |

## Bounds and limits

One step with one job run. A job run that waits for an event or a child run is not in the model: it has
started, and what it waits for still resumes it. A person who resumes one job run by itself is not in it
either. `RunMovesLegal` checks every step of the run against the table of [RunFSM](../common/README.md).
