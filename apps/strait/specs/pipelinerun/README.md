# Pipeline run and step runs

## Promise

A pipeline run is a row of `runs` with kind `pipeline`.

1. It takes only the moves of its kind (`RunMovesLegal`), each step run only the moves of
   `validStepTransitions` (`StepMovesLegal`), and its undo only those of `undoMoves` (`UndoMovesLegal`).
2. It is never in a state that the queue, a retry or a wake looks for (`NeverInQueue`).
3. A run that is over stays as it ended, whatever happens to its undo (`FinalStays`), and holds no
   open step (`NoOpenStepInEndedRun`) and no queued or running job run of its steps (`NoLiveJobInEndedRun`).
4. Only a run that ended without completing has an undo (`UndoAfterEnd`), and nothing deletes a run
   whose undo still runs (`UndoKeepsRun`).
5. A paused run has a step left to resume or a completion check that ends it (`PausedRunHasWork`).
6. A running run ends (`PipelineEnds`), and so does an undo (`UndoEnds`), also when a limit held a
   step back, a condition skipped one, a step could not start, a cost waited for an approval or a retry took
   every step over.
7. A step starts only once each step it depends on completed, was skipped, or failed or was canceled
   under `continue` (`StartsAfterDeps`), and no step after a failed or canceled one under
   `skip_dependents` starts (`NothingAfterSkippedFailure`). A run completes only when no step failed or
   was canceled against its policy (`CompletedDidItsWork`).
8. A step never points to an output that is gone (`KeyHasItsValue`, `OutputIsKept`), also when a retry, an undo, the next
   step or an event uses it. No output stays without an owner (`OwnersExist`, `FreeValuesGo`). See
   [Large outputs](#large-outputs).

The tables are the shared modules `RunFSM.tla` and `StepRunFSM.tla` in [common](../common/README.md),
compared with the Go code. The model has three steps in a chain: `b` depends on `a`, `c` on `b`. Every
write the engine makes to one of the three states is a step here.

A step run that has not started is `pending` when it was ready when it was stored, and `waiting`
otherwise: for a dependency, or for a limit of the run. A step that started is `running` (its job
runs) or `waiting` with a start time (`begun` in the model): for an approval, an event, a sleep, or the
approval of its cost.

A pipeline run is a row of `runs` with kind `pipeline`. The status the API shows is `runs.state`.

## What each action stands for

| Action | Code |
|---|---|
| `Init` | `initialPipelineStepRuns` and `startPipelineRun` (`internal/pipelines/engine.go`, `CreatePipelineRunBootstrap`): the run is inserted running with its steps, `pending` with no dependency and `waiting` with one. A retry (`retryStepRuns`, `internal/pipelines/engine_retry.go`) stores the steps it takes over `completed` and a step whose dependencies are all taken over `pending`. `startFirstSteps` checks a run with no open step at once (PIPE-234) |
| `Begin` | `startStep`, `startJobSteps`, `StartStepRuns` and `StepStartWrite` (`internal/store/pipeline_transition.go`, `status IN ('pending', 'waiting') AND started_at IS NULL`): a job step becomes running when its job run is enqueued, a wait step becomes waiting with a start time |
| `Hold` | `startReady` with `holdAsWaiting`, `internal/pipelines/advance.go`: a first step that `max_parallel_steps`, its resource class or its concurrency key holds back goes from pending to waiting (PIPE-076). A later step is stored waiting, so its hold writes nothing. A step whose child pipeline is at `max_concurrent_runs`, or whose project is suspended, is held the same way (`waitForChild`, `internal/pipelines/unstartable.go`), and its `step_advance` timer is the fairness of `Begin` (PIPE-305) |
| `Skip` | `startReady`: a ready step whose condition is false is skipped, and `finishSteps` counts it for its dependents and checks the run (PIPE-041, PIPE-221) |
| `Gate`, `Release` | `holdAtCostGate`, `requestApproval` (`internal/pipelines/engine_steps.go`, `approvals.go`): a job step over its cost limit waits for an approval with a start time. `resolveApprovals` and `ReleaseApprovedStepRuns` clear the start time of an approved one, which then starts as a held step does |
| `Operate` | `SkipStep` and `ForceCompleteStep`, `internal/pipelines/callback_progression.go`: an operator skips or completes a pending or waiting step, whatever its dependencies, and the step is counted |
| `Repair` | `repairWaitingStepsWithoutWait`, `internal/scheduler/reaper.go`, and `ReopenWaitingStepRun` or its batch `ReopenWaitingStepRuns`, `internal/store/pipeline_step_durability.go`: a step that waits with neither an approval nor an event trigger loses its start time and stays waiting, and `ReconcilePipelineRun` starts it again (DUR-031) |
| `StepOk` | `checkPipelineCompletion`, `internal/pipelines/callback_progression.go`: the job run, event, sleep or approval ends and the step completes, which owes the run a completion check |
| `FailEnd` | `applyFailurePolicy` (`internal/pipelines/advance.go`), `failPipelineAndCancel` and `skipDependentSteps` (`internal/pipelines/callback_retry.go`), `SkipStepRunsByRefs`: the step's `on_failure` policy decides between failing the run (a running or paused one), skipping every step after it that has not started or waits (PIPE-084), and continuing |
| `JobFails` | `finishJobStep` and `jobStepEnd`, `internal/pipelines/callback.go`: the job run of a running step ends failed, timed out, expired or in the dead letter |
| `JobCanceled` | `CancelJobRuns`, `internal/pipelines/job_cancel.go`, and `OnJobRunTerminal` for a canceled run: somebody cancels the job run of a step by itself. The step ends `canceled` and takes the failure policy of a failed one (`endedBadly`) |
| `StartFailed` | `failUnstarted`, `internal/pipelines/unstartable.go`: the definition or the data of a ready step keeps it from starting, and it fails as any other step does. A pending one is held first, in the same transaction (PIPE-303) |
| `WaitFails` | `TimerDriver.apply`, `internal/pipelines/timers.go` (`TimeOutEventWaits`), the end of an approval (`resolveApprovals`, `internal/pipelines/approvals.go`), and the event trigger cancel in `internal/api/event_triggers.go`: the step run of a waiting step fails, a move of the step table |
| `Check` | `checkPipelineCompletion`: with no open step left the run completes, or fails when a failed step blocks (`hasBlockingFailedStep`: any failed or canceled step whose policy is not `continue`, so a failure under `skip_dependents` ends the run failed once the other branches end) |
| `Reconcile_` | `ReconcilePipelineRun`, `ListStalledPipelineRuns`, `internal/pipelines/callback_progression.go`, `internal/store/pipeline_runs.go`: the stalled-run pass closes a running run whose steps are all final |
| `Pause` | `handlePausePipelineRun`, `internal/api/pipeline_runs.go` |
| `Resume` | `handleResumePipelineRun`, `ResumePipelineRun`: paused to running, then the runnable steps start; it does not check completion |
| `Cancel` | `handleCancelPipelineRun`, `handleBulkCancelPipelineRuns`, `StepCallback.EndRuns`, `internal/pipelines/end_run.go`: any run that is not over, and the steps still open. The child runs below it end canceled the same way; the model has one run |
| `Expire` | `TimerDriver.timeOutPipeline`, `internal/pipelines/timers.go`: a running or paused run past its timeout |
| `BeginUndo`, `EndUndo` | `CheckUndoMove`, `beginUndo` and `endUndo` in `internal/pipelines/undo.go`: a run that ended without completing starts its undo, which ends done or failed. The order of the undo steps, and what they wait for, is [undo](../undo/README.md) |
| `Retry` | `handleRetryPipelineStep`, `handleReplayPipelineSubtree`: the new linked run is a row of its own, which starts as `Init` with the steps it takes over |
| `Delete` | `DeleteRetainedRuns`, and the delete of a project |
| `JobLoop` | only in a Broken configuration: a loop for job runs that does not name its kinds |
| `LateAnswer` | `RecordLateRunResult`: the job of a step that was canceled with its run answers after all |
| `PlanUndo` | `planUndo`, `NewUndoPlan` and `CreateUndoSteps`: the output of a step, or the late result of its job run, goes to its undo step |
| `SourceGone` | `DeleteRetainedRuns` for a job run, `DeleteRetainedPipelineRuns` for a child run, and the retention of events |
| `EmitGone` | the same retention, for the event `SendKeyEvent` wrote for a step with `event_emit_key` |
| `RetryGone` | `DeleteRetainedPipelineRuns` for the new run of a retry |
| `Sweep` | `store.ClaimDueBigValues` and the steps after it, as one step here |
| `TakeLater` | a step that takes its output after the transaction that ended it; only in a Broken configuration |

## Large outputs

An output over the inline limit goes to object storage, and the row of the step holds its key. A value lives while a row of
`big_value_refs` names an owner. So every place that writes the key takes the value (`store.TakeEachBigValue`) in the same
transaction. A transition that needs the bytes of a value, or has to upload some, gives up, moves them with no transaction open
and runs again (`internal/pipelines/values.go`). These are the places that write or copy an output:

| Place | Code | Rule |
|---|---|---|
| The end of a job step | `ResolveStepRuns` through `finishSteps` and `jobStepEnd` | the step takes the value from the job run. `ApplyOutputTransform` makes a new value of the job run, uploaded before the transaction |
| A worker that ends a step | `takeResult` and `storeResult` in `internal/worker/run_values.go`, and the result route of the API | the job run takes the value before it ends, as any other run does |
| An event, received by a wait | `ReceiveEvents` copies the payload to the wait and to the step | the payload of an event is always in its row, so the output of such a step is too |
| A sleep | `FinishSleeps` | always small |
| A child pipeline | `propagateToParent` with `aggregateChildStepOutputs` | the collected outputs are a new value of the child run, uploaded before the transaction, which the parent step takes. The child run can be deleted while its parent still works |
| An operator completes a step | `ForceCompleteStep`, for a large result through `finishSteps` | the result is a new value of the pipeline run, uploaded before the transaction, which the step takes |
| A retry or a replay | `retryStepRuns`, stored by `CreatePipelineRunBootstrap` | the new step takes the value from the old one. `retryRun` reads the old steps before its transaction, so the take refuses (`ErrRetryRefused`) when the old run is gone by then |
| The input of the next step, or of a child run | `parentOutputs` and `mergePayloads` | the new job run gets its whole payload as a new value, uploaded for the id it will have. The payload of a child run stays in its row. An owner is also the only one who may read a value (`LookupBigValue`), so a step that takes its output in this transaction is read through who it takes it from |
| The event of a step | `SendKeyEvent` with the output as payload | the event holds the bytes in its row, so it needs no value. The model also covers an event that takes the value |
| The undo | `CreateUndoSteps` writes the key into `compensation_runs.original_output_ref` and leaves the output out of `input` | the undo step takes the value. For a late answer it comes from the job run, which goes before the pipeline run does |
| The end of an undo job | `SettleUndoSteps` copies `runs.result` | the undo step takes the value from the undo job run in the same way |
| A late answer | `RecordLateRunResult` | the job run takes the value too, although it is over. An answer whose value it cannot take is kept as a failure |

The delete of a pipeline run (`deleteStepsOfPipelineRunsSQL`) and the delete of a pipeline (`releaseStepsOfPipelineSQL`) let go
of the values of the steps and of the undo steps in the same transaction, as the delete of other runs does for a run. The purge of
a project drops every reference of the project (`purgeBigValues`). `TestConform_LargeStepOutput_PIPE051` and the tests beside it
hold the code to these rules.

## Run

```sh
cd apps/strait
scripts/check-specs.sh pipelinerun
```

| Configuration | What it is | Result |
|---|---|---|
| `PipelineRun.cfg` | three job steps with `fail_pipeline`: holds, conditions, cost gates, a retry that takes steps over, operator skips and completes, one repair, one pause, a timeout, the undo and retention | holds, 157,745 states |
| `PipelineRunSkip.cfg`, `PipelineRunContinue.cfg` | the same with `skip_dependents` and `continue` on `a` | hold, 162,601 and 190,135 states |
| `PipelineRunWait.cfg`, `PipelineRunWaitTimeout.cfg` | `a` is a wait step that is answered, or times out | hold, 85,565 and 88,309 states |
| `PipelineRunNoReconcile.cfg` | without the stalled-run pass every run still ends | holds |
| `PipelineRunJobCanceled.cfg`, `PipelineRunJobCanceledSkip.cfg`, `PipelineRunJobCanceledContinue.cfg` | somebody cancels the job run of a step by itself, with each policy on `a`; no holds, conditions, gates, retry or undo | hold |
| `PipelineRunBrokenJobCanceledBlocks.cfg` | a canceled step counts for nobody | breaks `PipelineEnds` |
| `PipelineRunBrokenJobCanceledCompletes.cfg` | the same, at the end of the run | breaks `CompletedDidItsWork` |
| `PipelineRunUnstartable.cfg`, `PipelineRunUnstartableSkip.cfg`, `PipelineRunUnstartableContinue.cfg` | `a` and `b` cannot start, with each policy on `a` | hold |
| `PipelineRunBrokenUnstartable.cfg` | a step that cannot start rolls back the transaction that readied it | breaks `PipelineEnds` |
| `PipelineRunOutput.cfg` | large outputs of `a` and `b`, with the events they send, the undo, a late answer, a retry and retention | holds, 26,462 states |
| `PipelineRunOutputWait.cfg` | the same where `a` is a wait that gets its output from an event | holds, 41,296 states |
| `PipelineRunOutputChild.cfg` | the same where `a` is a child pipeline run | holds, 26,627 states |
| `PipelineRunBrokenOutputLate.cfg`, `PipelineRunBrokenOutputLateChild.cfg` | a step takes its output after the transaction that ended it | breaks `KeyHasItsValue` |
| `PipelineRunBrokenOutputRetry.cfg` | a retry copies the key and does not take the value | breaks `KeyHasItsValue`, once the old run is deleted |
| `PipelineRunBrokenOutputUndo.cfg` | an undo step copies the key and does not take the value | breaks `KeyHasItsValue`, for a late answer |
| `PipelineRunBrokenOutputLateAnswer.cfg` | a job run keeps the key of a late answer and does not take the value | breaks `KeyHasItsValue` |
| `PipelineRunBrokenOutputEvent.cfg` | the event of a step names the output and does not take the value | breaks `KeyHasItsValue` |
| `PipelineRunBrokenOutputDelete.cfg` | the delete of a run leaves the references of its steps and of its undo | breaks `OwnersExist` |
| `PipelineRunBroken.cfg` | a failed pipeline leaves its open steps | breaks `NoOpenStepInEndedRun` |
| `PipelineRunBrokenFailWhilePaused.cfg` | a step that fails in a paused run leaves it paused | breaks `PausedRunHasWork` |
| `PipelineRunBrokenRetryReopens.cfg` | a retry takes the failed run back to running | breaks `FinalStays` |
| `PipelineRunBrokenCancelUndo.cfg` | a cancel during the undo ends the run a second time, as `canceled` | breaks `FinalStays` |
| `PipelineRunBrokenUndoDeleted.cfg` | retention looks at the state alone | breaks `UndoKeepsRun` |
| `PipelineRunBrokenFailLeavesJobs.cfg` | a step failure that fails the run cancels its open steps and leaves their job runs queued or running | breaks `NoLiveJobInEndedRun` |
| `PipelineRunBrokenJobLoop.cfg` | a loop for job runs forgets the kind | breaks `NeverInQueue` |
| `PipelineRunBrokenStartsEarly.cfg` | a step starts without waiting for its dependencies | breaks `StartsAfterDeps` |
| `PipelineRunBrokenHeldStays.cfg` | a first step a limit held back to waiting is never started | breaks `PipelineEnds` |
| `PipelineRunBrokenSkipBlocks.cfg` | a step its condition skipped does not count for its dependents | breaks `PipelineEnds` |
| `PipelineRunBrokenSkipNext.cfg` | `skip_dependents` skips only the next step, and the one after it runs | breaks `NothingAfterSkippedFailure` |
| `PipelineRunBrokenSkipRunning.cfg` | `skip_dependents` skips a dependent that runs | breaks `StepMovesLegal` |
| `PipelineRunBrokenRetryNothingLeft.cfg` | a retry that takes every step over is not checked at its start | breaks `PipelineEnds` |
| `PipelineRunBrokenGateStays.cfg` | an approved cost leaves the step waiting with its start time | breaks `PipelineEnds` |
| `PipelineRunBrokenRepairReopens.cfg` | the reaper repairs a waiting step by moving it back to pending | breaks `StepMovesLegal` |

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

4. `SkipStepRunsByRefs` skipped every step after a failure under `skip_dependents` that had not ended,
   a running one too: `running` to `skipped` is no move of the table, and the job run went on with no
   step to end. It is reached when an operator completes a step between the failed one and a later
   one, which then starts. It now skips only pending and waiting steps (`PipelineRunBrokenSkipRunning.cfg`,
   `TestConform_SkipStepRunsByRefsLeavesStartedSteps` in `internal/store/pipeline_step_runs_integration_test.go`).
5. The reaper's repair of a step that lost its wait (`ReopenWaitingStepRun`) moved it from `waiting`
   back to `pending`, no move of the table. It now clears the start time and leaves the step waiting,
   as `ReleaseApprovedStepRuns` does for an approved cost, and the engine starts it again
   (`PipelineRunBrokenRepairReopens.cfg`, `TestConform_RepairedWaitAsksAgain` in
   `internal/pipelines/wait_repair_integration_test.go`).

Observations that are not violations of the tables:

- `ListStalledPipelineRuns` selects `running` runs with no `running` step, so a run that waits on
  an approval, an event or a sleep for longer than the threshold counts as stalled. With
  `WF_STALL_ACTION=fail_pipeline` such a run would be failed; the default, `reconcile`, only
  closes runs whose steps are all final and is safe.
- `domain.ValidateStepTransition` and `domain.TransitionStep` have no production caller.

## Bounds and limits

Three steps in a chain, one pause, one retry, one repair, and no undo steps of its own: `BeginUndo`
and `EndUndo` only move `undo_state`. A retry may take over any set of steps whose dependencies it took
over too or failed under `continue`. Holds, conditions, cost gates and operator moves may happen at
any time they are enabled. The run's timeout is a step that can happen at any time. The
steps of a child pipeline, branches, loops and the fan-out of a step into several job runs are
not modelled. The job run of a step is the "job" kind folded into one `running` state, with `jobs` naming the steps whose job run is still queued or running; its own
states are in [runs](../runs/README.md).

Large outputs are checked without holds, conditions, gates, repairs, pauses and the timeout, and only `a` and `b` have one. The
upload, its grace and the race of a take and a sweep are in [bigvalue](../bigvalue/README.md). There is no broken version for the
payload of the next step: retention deletes its job run before the steps, so the value outlives it anyway. The purge of a
project is left out. `SourceGone` lets the event of a wait go as soon as the step ended, which is earlier than the sweep of events does.
