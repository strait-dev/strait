# Workflow run and step runs

## Promise

A workflow run moves only along the edges of `validWorkflowTransitions`, and each of its step runs
moves only along the edges of `validStepTransitions` (`internal/domain/workflow_fsm.go`), except
that an operator's retry takes a step that ended back to pending (`validStepReopens`). A run that
is over holds no open step, a paused run has a step left to resume or a completion check that
ends it, and a running run ends.

The tables are the shared modules `WorkflowFSM.tla` and `StepRunFSM.tla` in [common](../common/README.md),
compared with the Go code by `TestSpecsWorkflowFSMsMatchDomain`. The model has two steps, `a` and
`b`, and `b` depends on `a`. Every write the engine makes to either status is a step here, so a
write the tables do not list is a violation of `WfMovesLegal` or `StepMovesLegal`.

The main configuration passes: with job steps, `fail_workflow`, one pause, a timeout of the run,
compensation and the stalled-run pass, every move is inside the tables and every run ends. The
model once found three moves of the code that the tables did not list or that the code refused;
each is fixed and has a configuration that passes, and a mutation that shows the check can fail
(see Findings that were fixed).

## What each action stands for

| Action | Code |
|---|---|
| `Start` | `startStep`, `internal/workflow/engine_steps.go`: the run moves from pending to running, then the steps with no dependency start (`startFirstSteps`, `internal/workflow/engine.go`, under the limits and conditions of every later step, which the model leaves out) |
| `Begin` | `startStep`: a job step becomes running when its job run is enqueued, a wait step becomes waiting |
| `StepOk` | `checkWorkflowCompletion`, `internal/workflow/callback_progression.go`: the job run, event, sleep or approval ends and the step completes, which owes the run a completion check |
| `FailEnd` | `handleFailedStep`, `failWorkflowAndCancel`, `internal/workflow/callback_retry.go`: the step's `on_failure` policy decides between failing the run (a running or paused one), skipping the dependents and continuing |
| `JobFails` | `handleFailedStep`: the job run of a running step ends failed, timed out or canceled |
| `WaitFails` | `TimerDriver.apply`, `internal/workflow/timers.go` (`TimeOutApprovals`, `TimeOutEventWaits`), and the event trigger cancel in `internal/api/event_triggers.go`: the step run of a waiting step fails, a move of the step table |
| `Check` | `checkWorkflowCompletion`: with no open step left the run completes, or fails when a failed step blocks |
| `Reconcile_` | `ReconcileWorkflowRun`, `ListStalledWorkflowRuns`, `internal/workflow/callback_progression.go`, `internal/store/workflow_runs.go`: the stalled-run pass closes a running run whose steps are all final |
| `Pause` | `handlePauseWorkflowRun`, `internal/api/workflow_runs.go` |
| `Resume` | `handleResumeWorkflowRun`, `ResumeWorkflowRun`: paused to running, then the runnable steps start; it does not check completion |
| `Cancel` | `handleCancelWorkflowRun`, `handleBulkCancelWorkflowRuns`, `StepCallback.EndRuns`, `internal/workflow/end_run.go`: any run that is not over, and the steps still open. The child runs below it end canceled the same way; the model has one run |
| `Expire` | `TimerDriver.timeOutWorkflow`, `internal/workflow/timers.go`: a running or paused run past its timeout |
| `BeginCompensation`, `EndCompensation` | `UpdateWorkflowRunStatus`, `ValidateWorkflowTransition`, `handleCompensationJobTerminal`: a failed or timed out run compensates and ends compensated or compensation_failed |
| `Retry` | `handleRetryWorkflowStep`, `handleReplayWorkflowSubtree`, `ReopenSteps`, `internal/workflow/callback_reopen.go`: reopen a failed or timed out run and reset an ended step to pending |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/workflowrun
everystate WorkflowRun.tla                                                     # exit 0: the code
everystate -config WorkflowRunSkip.cfg WorkflowRun.tla                         # exit 0: skip_dependents
everystate -config WorkflowRunContinue.cfg WorkflowRun.tla                     # exit 0: continue
everystate -config WorkflowRunWait.cfg WorkflowRun.tla                         # exit 0: a wait step that does not time out
everystate -config WorkflowRunWaitTimeout.cfg WorkflowRun.tla                  # exit 0: a wait step that times out
everystate -config WorkflowRunRetry.cfg WorkflowRun.tla                        # exit 0: the retry and replay routes
everystate -config WorkflowRunFailWhilePaused.cfg WorkflowRun.tla              # exit 0: a step fails in a paused run
everystate -config WorkflowRunNoReconcile.cfg WorkflowRun.tla                  # exit 0: every run ends without the stalled-run pass
everystate -config WorkflowRunBroken.cfg WorkflowRun.tla                       # exit 12, NoOpenStepInEndedRun: no cancel of open steps
everystate -config WorkflowRunBrokenFailWhilePaused.cfg WorkflowRun.tla        # exit 12, PausedRunHasWork: the paused run is left paused
everystate -config WorkflowRunBrokenRetryKeepsRunEnded.cfg WorkflowRun.tla     # exit 12, NoOpenStepInEndedRun: a retry that leaves the run failed
```

## Findings that were fixed

Each trace came from the model and was reproduced against the real store. Each fix has an
integration test that failed before it (`internal/workflow/fsm_findings_integration_test.go`,
`internal/api/workflow_reopen_integration_test.go`).

1. **A waiting step fails outside the step run table.** The timer driver's approval and event
   timeouts and the cancel of an event trigger fail a step run that is `waiting`. The table now
   lists `waiting` to `failed`, the move the code makes (`WorkflowRunWaitTimeout.cfg`).
   `FSM-001` fires both timeouts and checks the move against `ValidateStepTransition`.
2. **The retry and replay routes could not work.** Both called `UpdateStepRunStatus` with
   `pending` on a step that ended, which the store refuses, passed a column the store does not
   know, and reopened a failed run along an edge the table did not list, so every call answered
   409. They now call `StepCallback.ReopenSteps`: a failed or timed out run goes back to `running`
   (`failed` and `timed_out` to `running` are moves of the table), the steps named go back to
   pending along `validStepReopens` (a separate set, so a step that ended stays final for every
   write of the engine), the counts each step gave its dependents are corrected, and the steps
   that are ready start. The model's `Retry` step carries the refusals: a run that completed,
   was canceled or compensated is not reopened, a step whose dependencies did not finish would
   never start, and a step whose dependents already ran is replayed with them. A refusal is a
   409 and changes nothing (`WorkflowRunRetry.cfg`, `WorkflowRunBrokenRetryKeepsRunEnded.cfg`).
3. **A step that fails while the run is paused left the run paused.** `failWorkflowAndCancel`
   moved the run to failed only when it was `running`, so a paused run kept no step to resume
   (`WorkflowRunFailWhilePaused.cfg`, and `WorkflowRunBrokenFailWhilePaused.cfg` shows the old
   behaviour). The stalled-run pass is no longer needed for this path: no configuration of the
   model needs it for a run to end (`WorkflowRunNoReconcile.cfg`), so it stays as a repair for a
   process that died between two writes, not as part of the happy path.

Observations that are not violations of the tables:

- `ListStalledWorkflowRuns` selects `running` runs with no `running` step, so a run that waits on
  an approval, an event or a sleep for longer than the threshold counts as stalled. With
  `WF_STALL_ACTION=fail_workflow` such a run would be failed; the default, `reconcile`, only
  closes runs whose steps are all final and is safe.
- `failWorkflowAndCancel` cancels the step runs and not their job runs; a timeout and a cancel do.
- `domain.ValidateStepTransition` and `domain.TransitionStep` have no production caller.

## Bounds and limits

Two steps, one pause, one retry, no compensation job of its own: `Compensate` only moves
the run through `compensating`. The run's timeout is a step that can happen at any time. The
steps of a child workflow, branches, loops and the fan-out of a step into several job runs are
not modelled. The job run of a step is the "job" kind folded into one `running` state; its own
states are in [runs](../runs/README.md).
