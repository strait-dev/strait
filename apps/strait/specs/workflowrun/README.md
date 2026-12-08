# Workflow run and step runs

## Promise

A workflow run moves only along the edges of `validWorkflowTransitions`, and each of its step runs
moves only along the edges of `validStepTransitions` (`internal/domain/workflow_fsm.go`). A run
that is over holds no open step, a paused run has a step left to resume, and a running run ends.

The tables are the shared modules `WorkflowFSM.tla` and `StepRunFSM.tla` in [common](../common/README.md),
compared with the Go code by `TestSpecsWorkflowFSMsMatchDomain`. The model has two steps, `a` and
`b`, and `b` depends on `a`. Every write the engine makes to either status is a step here, so a
write the tables do not list is a violation of `WfMovesLegal` or `StepMovesLegal`.

The main configuration passes: with job steps, `fail_workflow`, one pause, a timeout of the run,
compensation and the stalled-run pass, every move is inside the tables and every run ends. The
three findings below are moves the code makes that the tables do not list.

## What each action stands for

| Action | Code |
|---|---|
| `Start` | `startStep`, `internal/workflow/engine_steps.go`: the run moves from pending to running, then the steps with no dependency start |
| `Begin` | `startStep`: a job step becomes running when its job run is enqueued, a wait step becomes waiting |
| `StepOk` | `checkWorkflowCompletion`, `internal/workflow/callback_progression.go`: the job run, event, sleep or approval ends and the step completes, which owes the run a completion check |
| `FailEnd` | `handleFailedStep`, `failWorkflowAndCancel`, `internal/workflow/callback_retry.go`: the step's `on_failure` policy decides between failing the run, skipping the dependents and continuing |
| `JobFails` | `handleFailedStep`: the job run of a running step ends failed, timed out or canceled |
| `WaitFails` | `TimerDriver.apply`, `internal/workflow/timers.go` (`TimeOutApprovals`, `TimeOutEventWaits`), and the event trigger cancel in `internal/api/event_triggers.go`: the step run of a waiting step fails |
| `Check` | `checkWorkflowCompletion`: with no open step left the run completes, or fails when a failed step blocks |
| `Reconcile_` | `ReconcileWorkflowRun`, `ListStalledWorkflowRuns`, `internal/workflow/callback_progression.go`, `internal/store/workflow_runs.go`: the stalled-run pass closes a running run whose steps are all final |
| `Pause` | `handlePauseWorkflowRun`, `internal/api/workflow_runs.go` |
| `Resume` | `handleResumeWorkflowRun`, `ResumeWorkflowRun`: paused to running, then the runnable steps start; it does not check completion |
| `Cancel` | `handleCancelWorkflowRun`, `CancelNonTerminalStepRuns`, `internal/store/workflow_step_runs.go`: any run that is not over, and the steps still open |
| `Expire` | `TimerDriver.timeOutWorkflow`, `internal/workflow/timers.go`: a running or paused run past its timeout |
| `BeginCompensation`, `EndCompensation` | `UpdateWorkflowRunStatus`, `ValidateWorkflowTransition`, `handleCompensationJobTerminal`: a failed or timed out run compensates and ends compensated or compensation_failed |
| `Retry` | `handleRetryWorkflowStep`, `handleReplayWorkflowSubtree`: reopen a run that ended and reset an ended step to pending |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/workflowrun
everystate WorkflowRun.tla                                                     # exit 0: the code
everystate -config WorkflowRunSkip.cfg WorkflowRun.tla                         # exit 0: skip_dependents
everystate -config WorkflowRunContinue.cfg WorkflowRun.tla                     # exit 0: continue
everystate -config WorkflowRunWait.cfg WorkflowRun.tla                         # exit 0: a wait step that does not time out
everystate -config WorkflowRunFindingWaitTimeout.cfg WorkflowRun.tla           # exit 13, StepMovesLegal
everystate -config WorkflowRunFindingRetryRefused.cfg WorkflowRun.tla          # exit 12, NoRefusedRetry
everystate -config WorkflowRunFindingFailWhilePaused.cfg WorkflowRun.tla       # exit 12, PausedRunHasWork
everystate -config WorkflowRunBroken.cfg WorkflowRun.tla                       # exit 12, NoOpenStepInEndedRun: no cancel of open steps
everystate -config WorkflowRunBrokenLiveNoReconcile.cfg WorkflowRun.tla        # exit 13, WorkflowEnds: no stalled-run pass
```

## Findings

None of these is fixed here: the code is in the workflow engine and its callback, which another
change is rewriting. Each trace comes from the model; the first two were also reproduced against
the real store in a scratch integration test.

1. **A waiting step fails outside the step run table.** The timer driver's approval and event
   timeouts and the cancel of an event trigger fail a step run that is `waiting`. The table
   lists `waiting` to `running`, `skipped`, `canceled` and `completed` only; `waiting` to `failed`
   exists in the journal table of `StepState` and not in this one. `UpdateStepRunStatus` checks
   only that a final step is not left, and nothing in production calls `ValidateStepTransition`,
   so the store accepts the write. Trace: `pending`, `Begin(a)` (waiting), `WaitFails(a)`
   (failed). Either the table gains the edge, or the three callers cancel the step and record the
   reason elsewhere.
2. **The retry and replay routes cannot work.** `handleRetryWorkflowStep` and
   `handleReplayWorkflowSubtree` call `UpdateStepRunStatus` with `pending` on a step that ended.
   The store guard (`status NOT IN ('completed','failed','skipped','canceled') OR status = $1`)
   finds no row and answers `ErrWorkflowStepRunNotFound`, which the API turns into 409. Reopening
   a failed run, `failed` to `running`, is refused by `ValidateWorkflowTransition`. The API tests
   use mocks of the store, so they did not see it. Trace: a failed run, `Retry(a)`, refused.
3. **A step that fails while the run is paused leaves the run paused.** `failWorkflowAndCancel`
   moves the run to failed only when it is `running`, cancels the open steps either way, and does
   not call `checkWorkflowCompletion`. The run stays `paused` with no step to resume. A later
   resume leaves it `running` with every step final until the stalled-run pass closes it, after
   `WF_STALL_THRESHOLD` (15 minutes by default). It is a delay and the run does end: the model
   shows the pass is load-bearing (`WorkflowRunBrokenLiveNoReconcile.cfg`). Trace: `Begin(a)`,
   `Pause`, `JobFails(a)`: the run is paused and both steps are final.

Observations that are not violations of the tables:

- `ListStalledWorkflowRuns` selects `running` runs with no `running` step, so a run that waits on
  an approval, an event or a sleep for longer than the threshold counts as stalled. With
  `WF_STALL_ACTION=fail_workflow` such a run would be failed; the default, `reconcile`, only
  closes runs whose steps are all final and is safe.
- `failWorkflowAndCancel` cancels the step runs and not their job runs; a timeout and a cancel do.
- `domain.ValidateStepTransition` and `domain.TransitionStep` have no production caller.

## Bounds and limits

Two steps, one pause, one retry attempt, no compensation job of its own: `Compensate` only moves
the run through `compensating`. The run's timeout is a step that can happen at any time. The
steps of a child workflow, branches, loops and the fan-out of a step into several job runs are
not modelled. The job run of a step is the "job" kind folded into one `running` state; its own
states are in [runs](../runs/README.md).
