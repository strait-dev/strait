# All step tools of one workflow run

Row 28 of the P5 specs: every step tool in one code-first workflow run, with kills, lost replies, late
messages, lost leases and repeated saves between any two steps. The promises of rows 2, 7, 10, 16 and 18
must hold while the tools are mixed. The function of the run is:

```ts
step.defer("d", undo)                              // a cleanup, saved as a defer row
const w = step.race({                              // two branches, each saved once
  A: () => step.run("r", work, { retries: 1 }),    // a run step with one retry
  B: () => step.waitForEvent("e", { timeoutMs }),  // an event, or the timeout (stands for a sleep)
})                                                 // the winner is the row "w"
return step.invoke("i", child)                     // a child run, after the race
```

Around it: pause and resume, cancel, the deadline, a deploy that changes the code, the cleanup run and the
sweep of old events. Every action follows the code of `v2-p5-part3` (checked again by agent I2 on the join):
the waits, the race, the invoke and the cleanup run are the joined code of agents E, F, G and H.

## Promises

1. Row 2. Only the claim that holds the open attempt writes a row (`NoStaleSave`). A finished row never
   changes (`SavedStays`). Every call goes on with the saved past (`SamePast`).
2. Row 7. An event is used once, and `e` ends once, by the event or by its timeout (`EventOnce`). An open
   wait never misses an event stored after the run was created (`EventNotLost`).
3. Row 10. A race has one winner, for ever (`OneWinner`).
4. Row 16. No save while paused, and the step in flight of a pause request is saved (`PauseKeepsStep`).
   A sleeping run has a wait that will wake it (`NoLostWake`). A pause request is not lost when the lease
   of its call runs out (`PauseNotLost`).
5. Row 8. One child for the invoke, heard once (`OneChild`). A cancel or the deadline stops the child at once,
   also one that starts later (`CancelStopsChild`), and every other end reaches it through the cancel timer
   (`CancelReachesChild`).
6. Rows 7 and 10. A branch that lost the race takes no event (`LostTakesNothing`), and the sweep of events
   deletes none that the open run may take (`EventNotLost`).
7. Row 18. One cleanup run, only after an end other than `code_changed`, never beside the last call
   (`OneCleanup`, `CleanupAlone`).
8. Rows 5 and 14, found here: a call that saved a step never counts as empty (`ProgressSurvives`), and code
   that did not change is never refused as changed (`NoFalseCodeChange`).
9. A final run stays final (`FinalStays`), and `runs.state` takes only code-first moves (`RunMovesLegal`).

## Rules the code must follow

Each rule is a constant; the Broken configuration of a rule turns it off.

| Constant | Rule |
|---|---|
| ClaimCheck | a save is written only under the open attempt of its claim |
| UseSavedRow | the client goes on with the row the save answers, not with what it sent |
| WinnerSaved | the winner of a race is a row, saved before the code sees it |
| OpenLooksBack | opening an event wait takes an event stored since the run was created |
| ResolveGuarded | a wait resolves only where it is still waiting |
| PauseIsRequest | a pause of a running run is a flag; the run moves when the call ends |
| CheckWaits | the end of a call looks at its blocked waits again under the run's lock |
| HoldCleanup | the cleanup run starts only once the last call is over |
| OneChildPerKey | the child has the id the opening fixed: a second start finds it and starts nothing |
| CancelChild | a cancel or the deadline cancels the runs below in its own transaction |
| StartChecksParent | the start of the child locks the parent and starts nothing for one that ended |
| LostOpensClosed | a wait opened under a branch that lost is closed as it opens (`workflow_branch_lost`) |
| SweepKeeps | the sweep of events keeps one that an unfinished run created before it may take |

Four fixes are constants too: MetFix, EndLocksAttempt, SweepPauses and EndClosesWaits (see Findings).
The code has the first three, so they are TRUE in every configuration but the mutation that turns one off;
EndClosesWaits is still FALSE in the configurations of the code as it is.

## What each action stands for

| Action | Code |
|---|---|
| `Claim` | the claim of a queued run: a new claim generation, the attempt opened, pause_requested reset |
| `SendDefer`, `SendRun`, `SendWait`, `PickWinner`, `SendInvoke` | the client saves the row of `step.defer`, `step.run`, `step.waitForEvent`, the race winner, `step.invoke` |
| `Resend` | the client sends the same save again after a lost reply (protocol: same bytes) |
| `Deliver` | the save reaches the server: store.SaveWorkflowSteps with workflowSaveSQL, which locks the run_attempts row, checks the claim, the open attempt and met, then inserts with ON CONFLICT; or refuses with claim_lost or code_changed |
| `EndRead`, `EndMove` | store.EndWorkflowCall: lockWorkflowCall locks the runs row and reads whether the claim saved, the decider picks the move, moveWorkflowCall writes it through updateRunStatusForAttempt |
| `Quit`, `Kill` | the client gives up a call, or its process dies |
| `LeaseOut` | the lease sweep ends the call of an attempt whose lease ran out: `workflows.LeaseSweep.SweepWorkflowLeases`, `store.Queries.EndStaleWorkflowCall` |
| `Event` | an event is stored (SendKeyEvent with its `workflow_event` timer) and matched by `fireWaitTimers` in a later transaction; between the two only the timeout of `e` can act, and it takes a stored event first, so the model makes them one step |
| `Timer` | `dueResults` of the `workflow_wait` timer of `e`: resolves the wait where it is still open, after a stored event |
| `StartChild` | the `workflow_invoke` timer: `store.StartWorkflowChild` locks the parent, and inserts the child with the id the opening fixed if the wait is open, the parent has not ended and `child_started_at` is empty |
| `ChildDone` | the child ends; its `workflow_child` timer resolves the wait of the parent (`ResolveWorkflowWaits`), or closes the open waits of a parent that ended (`closeWorkflowWaitsOfEndedRun`) |
| `CancelFire` | the `workflow_cancel_children` timer that every end with an open wait writes (`runWorkflowWaitEffect`): `ChildCancels` cancels the children of closed invoke waits (`ListWorkflowChildrenToCancel`) |
| `SweepEvent` | `store.SweepRetainedEvents` |
| `Pause`, `Resume` | `store.PauseWorkflowRun` (a flag on the open attempt, or paused at once with the note `workflow_run_pauses` from waiting), and `store.ResumeWorkflowRun` (`ResumesToWaiting`: back to waiting only when paused from waiting and no wait resolved since) |
| `EndRun` | `store.CancelWorkflowRun` or `TimerDriver.timeOutRuns`: the run ends and `cancelDescendantsOf` cancels the runs below in the same transaction |
| `Deploy` | a deploy that changes the code between two calls |
| `StartCleanup` | the cleanup run of the defer rows starts |

## Findings

Each finding was the code as it was. The first three are fixed, and their Broken configuration keeps the old code
as a mutation that fails on the promise it names. The fourth is still the code.

1. `WorkflowAllToolsBrokenMetResend.cfg`, `NoFalseCodeChange`. Call 1 saves `r` running. Call 2 walks
   the journal (met 1), and its first save holds `r` completed after its retry; the server updated the row
   and set saved_claim to 2. The reply is lost and the client sends the same bytes again. No row had
   saved_claim other than 2, so met 1 did not match, the answer was code_changed and the run went to the
   dead letter queue with no cleanup run. Protocol line 213 says a repeated save gets 200 and met is not
   checked. Fixed (MetFix): `workflow_run_steps.first_claim` keeps the claim that first saved a row, and met
   counts by it (migration 991000, workflow_journal_counts). Test:
   `store_test.TestSaveWorkflowSteps_ResentRetryIsNoCodeChange`.
2. `WorkflowAllToolsBrokenEndRace.cfg`, `ProgressSurvives`. The engine times a call out. lockWorkflowCall
   locked the run and read that the claim saved nothing. A save of the same claim committed in between,
   because it locks only the attempt. The move counted the call as empty: attempt plus one, or the dead
   letter queue at max_attempts, though the call saved a step. Fixed (EndLocksAttempt): workflowCallLockSQL
   locks the open attempt after the run while the claim holds it, and workflowCallSavedSQL reads what the
   claim saved in a later statement. Test: `store_test.TestEndWorkflowCall_SaveWaitsForTheEnd`.
3. Fixed: `WorkflowAllToolsBrokenSweepPause.cfg`, `PauseNotLost`, was this finding. A person asks to pause
   a running run. The lease of its call runs out; the sweep ends the call as failed and queues the run, and
   the next claim resets pause_requested. The pause is gone. The fix (SweepPauses): the sweep of workflow
   calls (`workflows.LeaseSweep`, `store.Queries.EndStaleWorkflowCall`) pauses a run that has a pause
   request. [workflowcall](../workflowcall/README.md) had the same finding.

4. `WorkflowAllToolsFindingChildRuns.cfg`, `CancelReachesChild` (found by I2 on the join). Call 1 opens the
   invoke and the child starts. Call 2 ends empty at max_attempts, so `EndWorkflowCall` moves the run to the
   dead letter queue. Neither the end of a call nor the lease sweep cancels a child: the move writes a
   `workflow_cancel_children` timer, but `ListWorkflowChildrenToCancel` reads only waits that are canceled or
   expired, and the invoke wait of an ended run stays open until its child ends. The child runs to its own
   end. The same holds after `code_changed` and a failed last call. Fix (EndClosesWaits): the cancel timer
   closes the open waits of an ended run first (`closeWorkflowWaitsOfEndedRun`), or the move cancels the
   runs below as a cancel does.

## Bounds

Every configuration: 2 calls, 1 fault (a kill, a lost reply, a repeated save, a lost lease, an engine
timeout, or a timer batch whose commit answer is lost), 2 attempts before the dead letter queue, one event,
one defer, one race of a run step with one retry against an event wait, one invoke with its child. The
exhaustive checks are split so that each fits a sandbox of 8 GB: `WorkflowAllTools.cfg` and
`WorkflowAllToolsFixed.cfg` have the cancel and the deadline, no pause and no deploy;
`WorkflowAllToolsPause.cfg` and `WorkflowAllToolsFixedPause.cfg` have 1 pause request and one deploy, no
cancel and no deadline. All of them at once (2 calls, 1 fault, 1 pause, ends and a deploy) are over 23
million states with 6.6 million still queued, past 6 GB: they run in the release check, with
`WorkflowAllToolsFixed.cfg` with `Deploys = TRUE` and `Pauses = 1`, on a larger machine or as a walk.

3 calls with 2 faults is too large to enumerate, so the release check runs it as two random walks of
1,000,000 behaviours each, with 3 calls, 2 faults and 2 pause requests:

```sh
cd apps/strait/specs/workflowall-tools
sed -e 's/MaxClaims = 2/MaxClaims = 3/' -e 's/MaxFaults = 1/MaxFaults = 2/' -e 's/Pauses = 0/Pauses = 2/' \
  -e 's/Deploys = FALSE/Deploys = TRUE/' WorkflowAllToolsFixed.cfg > /tmp/WorkflowAllToolsSimEnds.cfg
sed -e 's/Ends = TRUE/Ends = FALSE/' /tmp/WorkflowAllToolsSimEnds.cfg > /tmp/WorkflowAllToolsSim.cfg
everystate -workers auto -simulate num=1000000 -depth 120 -config /tmp/WorkflowAllToolsSim.cfg WorkflowAllTools.tla
everystate -workers auto -simulate num=1000000 -depth 120 -config /tmp/WorkflowAllToolsSimEnds.cfg WorkflowAllTools.tla
```

A walk picks among the enabled actions at random, and a cancel or the deadline is enabled at every step,
so with them a walk ends after 7 steps on average. The first walk leaves them out and averages 19 steps
(19.5 million states, 3 minutes 16 seconds); the second keeps them for the ends in the middle of a call
(3.5 million states, 35 seconds). Both passed on the model before the join. On the joined model
(child start, cancel timer, lost branches, event sweep) both pass again: 20.0 million states in
6 minutes 6 seconds, and 4.0 million states in 1 minute 14 seconds, each in 48 MB.
Both use the Fixed configuration, so that the open findings above do not stop the walk, and every
promise is checked.

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `WorkflowAllTools.cfg` | the code as it is (MetFix, EndLocksAttempt and SweepPauses on), ends, no pause or deploy | holds, 8,666,458 states |
| `WorkflowAllToolsPause.cfg` | the code as it is (MetFix, EndLocksAttempt and SweepPauses on), pause and deploy, no ends | holds, 13,258,207 states |
| `WorkflowAllToolsFixed.cfg` | the four fixes on, every promise, ends | holds, 6,180,385 states |
| `WorkflowAllToolsFixedPause.cfg` | the four fixes on, every promise, pause and deploy | holds, 7,385,455 states |
| `WorkflowAllToolsFindingChildRuns.cfg` | the code as it is | breaks `CancelReachesChild` |
| `WorkflowAllToolsBrokenMetResend.cfg` | met counts by the claim that last saved a row | breaks `NoFalseCodeChange` |
| `WorkflowAllToolsBrokenEndRace.cfg` | the end of a call locks only the run | breaks `ProgressSurvives` |
| `WorkflowAllToolsBrokenSweepPause.cfg` | the sweep fails a call whose run has a pause request | breaks `PauseNotLost` |
| `WorkflowAllToolsBroken.cfg` | no claim check on a save | breaks `NoStaleSave` |
| `WorkflowAllToolsBrokenOwnResult.cfg` | no claim check, and the client goes on with its own result | breaks `SamePast` |
| `WorkflowAllToolsBrokenWinnerUnsaved.cfg` | the winner is not a row | breaks `OneWinner` |
| `WorkflowAllToolsBrokenFromClaim.cfg` | an event wait looks only from the claim on | breaks `EventNotLost` |
| `WorkflowAllToolsBrokenBlindTimer.cfg` | the timeout resolves a wait that is no longer waiting | breaks `EventOnce` |
| `WorkflowAllToolsBrokenPauseFences.cfg` | a pause closes the attempt at once | breaks `PauseKeepsStep` |
| `WorkflowAllToolsBrokenBlindSleep.cfg` | the end of a call does not look at its waits again | breaks `NoLostWake` |
| `WorkflowAllToolsBrokenEarlyCleanup.cfg` | the cleanup run starts beside the last call | breaks `CleanupAlone` |
| `WorkflowAllToolsBrokenChildPerSave.cfg` | a start that runs again does not find the child | breaks `OneChild` |
| `WorkflowAllToolsBrokenLostCancel.cfg` | a cancel does not cancel the runs below | breaks `CancelStopsChild` |
| `WorkflowAllToolsBrokenStartParent.cfg` | the start of the child does not look at the parent | breaks `CancelStopsChild` |
| `WorkflowAllToolsBrokenLostEvent.cfg` | a wait of a lost branch opens as any other | breaks `LostTakesNothing` |
| `WorkflowAllToolsBrokenEarlySweep.cfg` | the sweep deletes events by their age alone | breaks `EventNotLost` |

## Left out

`step.all` and `select` are races with other ends and share their rules; one race stands for them. The wait
row of a lost branch is closed in the code by the next transaction that resolves waits of the run
(`CloseLostWorkflowWaits`), before it gives any result; the model closes it with the journal row. The child
of an invoke inside a lost branch is in [workflowwait](../workflowwait/README.md). A
code change is one deploy between calls; the journal compare itself is in
[workflowversion](../workflowversion/README.md). The model saves one row a message; max_steps and the
rounds of a group commit are not in it.

## Run

```sh
cd apps/strait/specs
../scripts/check-specs.sh workflowall-tools
```
