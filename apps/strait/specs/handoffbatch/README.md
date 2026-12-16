# Pipeline handoffs in batches

The process that ends a job run hands it on to its pipeline after the commit, off the completion
path: a bounded queue in memory, a few workers, and each worker takes up to a batch of runs from
the queue and records all their steps in one transaction. The model covers one engine process,
the queue, its workers, a batch that fails, the step_advance timer each run's end wrote, and kills
that forget everything in memory.

## Promise

The step after a finished run starts at most once, so no customer call repeats (`StartsOnce`). The
queue never holds more than its bound (`QueueBounded`). A run the process still holds is handed on
by a worker; only a drop from a full queue, a kill, or the failure of its own transaction leaves it
to its timer, so a batch that fails does not leave its other runs to the timer
(`TimerOnlyForLost`). Every finished run's step ends, whatever was dropped, failed or killed
(`EventuallyRecorded`).

## What each action stands for

| Action | Code |
|---|---|
| `End` | the statement that moves a job run to a final state (`store.moveRun`, `store.MoveRuns`, the completion batch of `internal/worker/completion_coalescer.go`), which carries `runStepAdvanceEffect`: the step_advance timer of its step, due `store.StepAdvanceGrace` later (`Backstop`) |
| `Notify`, `Room`, `GiveUp` | `Executor.notifyPipelineCallback` and `handoffQueue.Add` (`internal/worker/after_run_handoffs.go`): a run joins the queue, or waits up to `handoffRoomWait` for room and is then left to its timer. A handoff worker that ends a run never waits. `Bounded` is the bound of `handoffQueue.fits` (`handoffQueueLimit` runs, `handoffQueueBytes` bytes) |
| `Take` | `handoffQueue.take`: a worker takes up to `handoffBatchLimit` runs from the head of the queue; at most `afterRunLimit` workers |
| `Commit` | `Executor.handOff` and `StepCallback.OnJobRunsTerminal` (`internal/pipelines/callback.go`): `endRunsTogether`, `recordHandoffs`, `finishJobSteps`, `LockPipelineStepsByJobRunIDs`, one transaction for the steps of one project's runs |
| `FailBatch` | that transaction rolls back; `OnJobRunsTerminal` hands each run of the group on alone (`AloneOnFailure`), and `Executor.handOff` does the same after a panic of the batch |
| `CommitAlone` | `StepCallback.OnJobRunTerminal`, `finishRun`, one transaction for one run |
| `FailAlone` | that transaction rolls back; `scheduleStepRetry` writes the step's step_advance timer |
| `FireTimer` | `TimerDriver` fires a due step_advance row (`internal/pipelines/timers.go`): the transition again, from the rows as they are. A step that already ended is left as it is (`Guarded`: `finishJobSteps` skips a final step) |
| `Crash` | a kill of the process; `TestPipelineKilledBeforeHandoffBatch` kills it at `worker.before_handoff_batch` |

## Configurations

| Configuration | What it shows |
|---|---|
| `HandoffBatch.cfg` | passes: 4 runs, 2 workers, batches of 2, a queue of 2, 2 failing transactions, 2 kills (40,409 distinct states) |
| `HandoffBatchEarlyTimer.cfg` | passes: the same with a timer that may fire while its run is still queued or in a batch, which is what a handoff slower than the grace does (307,807 distinct states); `TimerOnlyForLost` does not apply there |
| `HandoffBatchBroken.cfg` | `Backstop = FALSE`: a run dropped from a full queue, or lost in a kill, leaves its step open for good (`EventuallyRecorded`) |
| `HandoffBatchBrokenDropsBatch.cfg` | `AloneOnFailure = FALSE`: a batch that fails leaves its other runs to the timer (`TimerOnlyForLost`) |
| `HandoffBatchBrokenUnguarded.cfg` | `Guarded = FALSE`: a timer that fires while a worker records the same step starts the next step twice (`StartsOnce`) |
| `HandoffBatchBrokenUnbounded.cfg` | `Bounded = FALSE`: a run is added to a full queue (`QueueBounded`) |

## Bounds and limits

The broken configurations use 3 runs, a queue of 1 and one kill. A run is the first step of a
pipeline of two steps: the model does not say what the transition does beyond starting the next
step once (`specs/steptransition` and `specs/pipelinerun` model that). Runs of several projects,
which the engine records in a transaction for each project, and the lock order of the steps
(`specs/lockorder`) are left out. The timer's due time is abstract: with `EarlyTimer = FALSE` it
fires only once the process no longer holds the run, which assumes a live handoff ends within
`store.StepAdvanceGrace`. The wait for room is abstract too: `GiveUp` may happen at any time.

## Run it

```sh
cd apps/strait && ./scripts/check-specs.sh handoffbatch
```
