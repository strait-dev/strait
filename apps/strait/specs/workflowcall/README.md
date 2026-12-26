# The calls of a workflow run

One code-first workflow run from its first call to its end: calls that save steps, one wait for an event, a pause, a
cancel, crashes, lost replies, lost leases and the cleanup run. The workflow of the model is step 1, a wait, step 3.

## Promises

1. Only the claim that holds the run saves a step (`NoStaleSave`).
2. A saved step is never replaced (`SavedStays`), and every call that went past a step went on with the saved result
   (`SamePast`).
3. A pause alone never throws away a step that customer code finished (`PauseKeepsStep`).
4. Crashes never end a run that makes progress (`ProgressSurvives`), and a run always ends (`Ends`).
5. A run that sleeps has an open wait that will wake it (`NoLostWake`).
6. A final run stays as it is (`FinalStays`), its journal too (`JournalEndsWithRun`), and a completed run has every step
   (`CompleteIsWhole`).
7. The cleanup run follows an end (`CleanupOnlyAtEnd`, `CleanupRuns`) and never runs beside a call that holds its lease
   (`CleanupAlone`, `NoStepInCleanup`).
8. A pause request is never lost: when the lease of its call runs out, the sweep pauses the run (`PauseNotLost`).
   The engine alone ends a call: the job routes of the SDK plane refuse a workflow run and the token of its call
   (`ScopedToken`), so no run is completed past the journal (`CompleteIsWhole`).
9. The outcome of a call that still holds its run is never thrown away for the lease sweep to run the code again
   (`OutcomeKept`): not when the connection breaks, and not when the database refuses the output.
10. `runs.state` takes only the moves a code-first run has in [RunFSM](../common/README.md) (`RunMovesLegal`).

## Rules the code must follow

1. **One locked check.** A save locks the open `run_attempts` row (`FOR UPDATE`), checks run, claim number and lease, and
   inserts the step in the same transaction. Every move that ends the right to save writes that row too.
2. **Use the answer.** The client goes on with the row the server returns, never with the result it computed.
3. **Look again before sleeping.** The end of a call locks the run, then reads its waits in a new statement. A wait that
   resolved and that the call has not heard of sends the run to `queued`. See [workflowwait](../workflowwait/README.md).
4. **A pause of a running run is a flag.** The state stays `running` and the claim stays open. The reply to the next save
   carries the flag, the call ends, and that move makes the run `paused`. If the lease runs out first, the sweep does it.
5. **Count only empty calls.** A lease that runs out adds one to the run's empty calls when its claim saved nothing new, and
   sets them to 0 when it did. At the limit the run is `dead_letter`. The model has one limit, `MaxEmpty`. The code picks
   it at the end of each call (`decider.emptyLimit`): more calls while the app cannot be reached and no policy is set.
6. **Hold the cleanup run** until the claim is over. See [workflowcleanup](../workflowcleanup/README.md).
7. **Three moves a job does not have:** `queued` to `paused`, `waiting` to `paused`, and `paused` to `waiting`. They are in the table of
   code-first kinds (`CheckRunMoveOf`, `internal/domain/run_kind_state.go`).

## What each action stands for

| Action | Code | Go and SQL |
|---|---|---|
| `Claim` | an engine claims the run and sends the call | `queue.pgQueClaimSQL` with `workflowClaimable`, then `workflows.Engine.RunCall` |
| `Retrace`, `Work` | the client takes a saved result, or runs the step | the SDK, not the server |
| `Save`, `SaveReplyLost` | the save statement; its reply is lost and the client sends it again | `store.SaveWorkflowSteps`, `workflowSaveSQL`, from `workflows.Saver.Save` and `Saver.SaveStreamSteps` |
| `Refused` | `claim_lost` or `run_ended` | `workflowSaveSQL`, answered by `Saver.Save` |
| `Check`, `LateWrite` | the same save as a read and a later write; only in a Broken configuration | none |
| `OpenWait` | the wait is opened | `workflowSaveSQL` writing a `waiting` row |
| `Event` | the wait is resolved | `store.ResolveWorkflowSteps`, `workflowResolveSQL` |
| `Hear` | the resolved wait is told to a live call | the save reply (`waits_resolved`) and `Saver.ReadSteps` |
| `Suspend`, `Complete`, `Continue` | the call ends as `waiting`, the run ends, or the run goes back to the queue | `workflows.Engine.End` and its decider, `store.EndWorkflowCall` with `workflowCallLockSQL` |
| `EndLost` | the connection breaks before the end committed: the engine writes it again | `workflows.Engine.writeEnd`, `store.RetryableWriteError` |
| `SuspendAnswerLost`, `CompleteAnswerLost` | the end committed and its answer was lost: the engine ends the call again, finds the claim gone and changes nothing (`Dropped`) | `workflows.Engine.writeEnd`, `store.EndWorkflowCall` |
| `EndRefused` | the statement of the end fails for the output each time, and the engine gives up; only in a Broken configuration. With `FailRefused`, `Complete` ends the run `failed` | the check of the decider, and `workflows.Engine.End` on `store.RefusedValue` |
| `YieldPaused`, `Dropped` | the other ends of a call | `store.EndWorkflowCall` |
| `Crash`, `LeaseOut` | a process dies; the sweep of leases ends its call as a failed one, or pauses the run when a pause was asked for (SweepPauses) | `workflows.LeaseSweep.SweepWorkflowLeases` from the reaper, `store.Queries.ListStaleWorkflowCalls` and `store.Queries.EndStaleWorkflowCall` (`workflowStaleLockSQL`, then the end of the call) |
| `Pause` | a pause of a running run is a flag | `store.RequestWorkflowPause`, `workflowPauseRequestSQL` |
| `Resume`, `Cancel`, `StartCleanup` | the API calls, and the cleanup run that becomes due; the cancel closes the attempt in its transaction | `store.Queries.CancelWorkflowRun` and the control routes of `internal/rest` |
| `SDKEnd` | a token on a job route of the SDK plane (`/complete`, `/fail`, `/continue`, `/heartbeat` and the rest) ends the run past the engine; only in a Broken configuration | refused by `api.Server.admitRunToken` with `workflowRunTokenScope`; without it, the handlers of `internal/rest/sdk.go` and `store.UpdateRunStatusForActiveRunScoped` |
| `LeaseEnds` | the lease of the attempt a cancel closed ends: the call reported its end, or time passed | the trigger `workflow_run_cleanup` makes the cleanup run due then |

A run that is `paused` with `open` stands for "running, pause asked for".

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `WorkflowCall.cfg` | the code: 5 calls, 3 faults, 1 pause, cancel | holds, 565,330 distinct states |
| `WorkflowCallLive.cfg` | 6 calls, 2 faults | every run ends, every cancel gets its cleanup, 116,537 states |
| `WorkflowCallRefused.cfg` | the output is one the database refuses | every run ends, 116,537 states |
| `WorkflowCallBroken.cfg` | no claim check | breaks `NoStaleSave` |
| `WorkflowCallBrokenUnlocked.cfg` | the check and the write are not one locked step | breaks `NoStaleSave` |
| `WorkflowCallBrokenOwnResult.cfg` | the client keeps its own result, and no claim check | breaks `SamePast` |
| `WorkflowCallBrokenBlindSleep.cfg` | the end of a call does not look at its wait | breaks `NoLostWake` |
| `WorkflowCallBrokenPauseFences.cfg` | a pause ends the claim, as `releasesRunClaim` does today | breaks `PauseKeepsStep` |
| `WorkflowCallBrokenCountAll.cfg` | every lost call counts | breaks `ProgressSurvives` |
| `WorkflowCallBrokenEarlyCleanup.cfg` | the cleanup run starts with the cancel | breaks `CleanupAlone` |
| `WorkflowCallBrokenLostEnd.cfg` | an end whose connection broke is not written again | breaks `OutcomeKept` |
| `WorkflowCallBrokenRefusedOutput.cfg` | an output the database refuses fails the statement of the end each time | breaks `OutcomeKept` |
| `WorkflowCallBrokenSDKScope.cfg` | the job routes of the SDK plane take the token of a call (2 calls, 1 fault) | breaks `CompleteIsWhole`: Claim, SDKEnd |
| `WorkflowCallBrokenSweepPause.cfg` | the lease sweep moves a run with a pause request to `queued`, and the next claim starts without it (the code before `EndStaleWorkflowCall`) | breaks `PauseNotLost`: Claim, Pause (a request), LeaseOut |

## Left out

Parallel branches, retries of a step, deadlines, several waits and the code version have models of their own. A process
cut off from Strait for longer than its lease can still run customer code beside the next call: no rule here stops that.

## Run

```sh
cd apps/strait
scripts/check-specs.sh workflowcall
```
