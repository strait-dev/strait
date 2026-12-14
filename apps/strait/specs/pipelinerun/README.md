# Pipeline run and step runs

## Promise

A pipeline run is a row of `runs` with kind `pipeline`.

1. It takes only the moves of its kind (`RunMovesLegal`), each step run only the moves of
   `validStepTransitions` (`StepMovesLegal`), and its undo only those of `undoMoves` (`UndoMovesLegal`).
2. It is never in a state that the queue, a retry or a wake looks for (`NeverInQueue`).
3. A run that is over stays as it ended, whatever happens to its undo (`FinalStays`), and holds no
   open step (`NoOpenStepInEndedRun`).
4. Only a run that ended without completing has an undo (`UndoAfterEnd`), and nothing deletes a run
   whose undo still runs (`UndoKeepsRun`).
5. A paused run has a step left to resume or a completion check that ends it (`PausedRunHasWork`).
6. A running run ends (`PipelineEnds`), and so does an undo (`UndoEnds`).

The tables are the shared modules `RunFSM.tla` and `StepRunFSM.tla` in [common](../common/README.md),
compared with the Go code. The model has two steps, `a` and `b`, and `b` depends on `a`. Every write
the engine makes to one of the three states is a step here.

The model is ahead of the code in three places, until pipeline runs are rows of `runs`:

- `pipeline_runs.status` still holds `pending` and the three words of an undo. `PipelineStatusOf` and
  `PipelineRunStatus.RunState` (`internal/domain/undo_state.go`) map them.
- The retry and replay routes reopen a failed run (`ReopenSteps`,
  `internal/pipelines/callback_reopen.go`). `PipelineRunBrokenRetryReopens.cfg` is that behavior. The
  routes have to make a new linked run instead.
- A cancel of a run that compensates makes it `canceled`. That is `PipelineRunBrokenCancelUndo.cfg`.

## What each action stands for

| Action | Code |
|---|---|
| `Init` | `startStep`, `internal/pipelines/engine_steps.go`: the run starts with its steps, then the steps with no dependency start (`startFirstSteps`, `internal/pipelines/engine.go`, under the limits and conditions of every later step, which the model leaves out) |
| `Begin` | `startStep`: a job step becomes running when its job run is enqueued, a wait step becomes waiting |
| `StepOk` | `checkPipelineCompletion`, `internal/pipelines/callback_progression.go`: the job run, event, sleep or approval ends and the step completes, which owes the run a completion check |
| `FailEnd` | `handleFailedStep`, `failPipelineAndCancel`, `internal/pipelines/callback_retry.go`: the step's `on_failure` policy decides between failing the run (a running or paused one), skipping the dependents and continuing |
| `JobFails` | `handleFailedStep`: the job run of a running step ends failed, timed out or canceled |
| `WaitFails` | `TimerDriver.apply`, `internal/pipelines/timers.go` (`TimeOutApprovals`, `TimeOutEventWaits`), and the event trigger cancel in `internal/api/event_triggers.go`: the step run of a waiting step fails, a move of the step table |
| `Check` | `checkPipelineCompletion`: with no open step left the run completes, or fails when a failed step blocks |
| `Reconcile_` | `ReconcilePipelineRun`, `ListStalledPipelineRuns`, `internal/pipelines/callback_progression.go`, `internal/store/pipeline_runs.go`: the stalled-run pass closes a running run whose steps are all final |
| `Pause` | `handlePausePipelineRun`, `internal/api/pipeline_runs.go` |
| `Resume` | `handleResumePipelineRun`, `ResumePipelineRun`: paused to running, then the runnable steps start; it does not check completion |
| `Cancel` | `handleCancelPipelineRun`, `handleBulkCancelPipelineRuns`, `StepCallback.EndRuns`, `internal/pipelines/end_run.go`: any run that is not over, and the steps still open. The child runs below it end canceled the same way; the model has one run |
| `Expire` | `TimerDriver.timeOutPipeline`, `internal/pipelines/timers.go`: a running or paused run past its timeout |
| `BeginUndo`, `EndUndo` | `CheckUndoMove`, `beginUndo` and `endUndo` in `internal/pipelines/undo.go`: a run that ended without completing starts its undo, which ends done or failed. The order of the undo steps, and what they wait for, is [undo](../undo/README.md) |
| `Retry` | `handleRetryPipelineStep`, `handleReplayPipelineSubtree`: the new linked run is a row of its own |
| `Delete` | `DeleteRetainedRuns`, and the delete of a project |
| `JobLoop` | only in a Broken configuration: a loop for job runs that does not name its kinds |

## Run

```sh
cd apps/strait
scripts/check-specs.sh pipelinerun
```

| Configuration | What it is | Result |
|---|---|---|
| `PipelineRun.cfg` | a job step with `fail_pipeline`, one pause, a timeout, the undo, a retry and retention | holds, 323 states |
| `PipelineRunSkip.cfg`, `PipelineRunContinue.cfg` | the same with `skip_dependents` and `continue` | hold, 390 and 542 states |
| `PipelineRunWait.cfg`, `PipelineRunWaitTimeout.cfg` | a wait step that is answered, or times out | hold |
| `PipelineRunNoReconcile.cfg` | without the stalled-run pass every run still ends | holds |
| `PipelineRunBroken.cfg` | a failed pipeline leaves its open steps | breaks `NoOpenStepInEndedRun` |
| `PipelineRunBrokenFailWhilePaused.cfg` | a step that fails in a paused run leaves it paused | breaks `PausedRunHasWork` |
| `PipelineRunBrokenRetryReopens.cfg` | a retry takes the failed run back to running | breaks `FinalStays` |
| `PipelineRunBrokenCancelUndo.cfg` | a cancel during the undo ends the run a second time, as `canceled` | breaks `FinalStays` |
| `PipelineRunBrokenUndoDeleted.cfg` | retention looks at the state alone | breaks `UndoKeepsRun` |
| `PipelineRunBrokenJobLoop.cfg` | a loop for job runs forgets the kind | breaks `NeverInQueue` |

## Findings that were fixed

The model once found three moves of the code that the tables did not list or that the code refused.
Each fix has an integration test (`internal/pipelines/fsm_findings_integration_test.go`,
`internal/api/pipeline_reopen_integration_test.go`).

1. A waiting step fails when its approval or event times out: `waiting` to `failed` is now a move of
   the step table (`PipelineRunWaitTimeout.cfg`).
2. The retry and replay routes could not work, because they reset a step that had ended. They now call
   `ReopenSteps`, which reopens the run too. With final runs that stay final, they become new linked runs.
3. A step that fails while the run is paused now fails the run. Before, the run kept no step to
   resume (`PipelineRunBrokenFailWhilePaused.cfg`).

Observations that are not violations of the tables:

- `ListStalledPipelineRuns` selects `running` runs with no `running` step, so a run that waits on
  an approval, an event or a sleep for longer than the threshold counts as stalled. With
  `WF_STALL_ACTION=fail_pipeline` such a run would be failed; the default, `reconcile`, only
  closes runs whose steps are all final and is safe.
- `failPipelineAndCancel` cancels the step runs and not their job runs; a timeout and a cancel do.
- `domain.ValidateStepTransition` and `domain.TransitionStep` have no production caller.

## Bounds and limits

Two steps, one pause, one retry, and no undo steps of its own: `BeginUndo` and `EndUndo` only move
`undo_state`. The run's timeout is a step that can happen at any time. The
steps of a child pipeline, branches, loops and the fan-out of a step into several job runs are
not modelled. The job run of a step is the "job" kind folded into one `running` state; its own
states are in [runs](../runs/README.md).
