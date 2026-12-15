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

Around it: pause and resume, cancel, the deadline, a deploy that changes the code, and the cleanup run.
The save, the end of a call, the pause request and the claim follow the engine branch (v2-p5-p3-engine).
The waits, the race, the invoke and the cleanup run follow design.md and protocol.md, because their code
is not written yet. Go names that live only on unmerged branches are written without code marks.

## Promises

1. Row 2. Only the claim that holds the open attempt writes a row (`NoStaleSave`). A finished row never
   changes (`SavedStays`). Every call goes on with the saved past (`SamePast`).
2. Row 7. An event is used once, and `e` ends once, by the event or by its timeout (`EventOnce`). An open
   wait never misses an event stored after the run was created (`EventNotLost`).
3. Row 10. A race has one winner, for ever (`OneWinner`).
4. Row 16. No save while paused, and the step in flight of a pause request is saved (`PauseKeepsStep`).
   A sleeping run has a wait that will wake it (`NoLostWake`). A pause request is not lost when the lease
   of its call runs out (`PauseNotLost`).
5. Row 8. One child for the invoke, heard once, and an end of the parent reaches the child (`OneChild`,
   `CancelReachesChild`).
6. Row 18. One cleanup run, only after an end other than `code_changed`, never beside the last call
   (`OneCleanup`, `CleanupAlone`).
7. Rows 5 and 14, found here: a call that saved a step never counts as empty (`ProgressSurvives`), and code
   that did not change is never refused as changed (`NoFalseCodeChange`).
8. A final run stays final (`FinalStays`), and `runs.state` takes only code-first moves (`RunMovesLegal`).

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
| OneChildPerKey | the child is created only by the insert of the invoke row |
| CancelChild | the end of the parent cancels its child in the same transaction |

Three fixes are constants too: MetFix, EndLocksAttempt and SweepPauses (see Findings). The code has the
first two, so `WorkflowAllTools.cfg` turns them on and checks their promises; SweepPauses is still FALSE there.

## What each action stands for

| Action | Code |
|---|---|
| `Claim` | the claim of a queued run: a new claim generation, the attempt opened, pause_requested reset |
| `SendDefer`, `SendRun`, `SendWait`, `PickWinner`, `SendInvoke` | the client saves the row of `step.defer`, `step.run`, `step.waitForEvent`, the race winner, `step.invoke` |
| `Resend` | the client sends the same save again after a lost reply (protocol: same bytes) |
| `Deliver` | the save reaches the server: store.SaveWorkflowSteps with workflowSaveSQL, which locks the run_attempts row, checks the claim, the open attempt and met, then inserts with ON CONFLICT; or refuses with claim_lost or code_changed |
| `EndRead`, `EndMove` | store.EndWorkflowCall: lockWorkflowCall locks the runs row and reads whether the claim saved, the decider picks the move, moveWorkflowCall writes it through updateRunStatusForAttempt |
| `Quit`, `Kill` | the client gives up a call, or its process dies |
| `LeaseOut` | the lease sweep ends the call of an attempt whose lease ran out |
| `Event`, `Timer`, `ChildDone` | an event is stored, the timeout of `e` fires, the child run ends; each resolves its wait where it is still waiting and wakes the run |
| `Pause`, `Resume` | store.RequestWorkflowPause (locks the run, then the attempt), and the resume |
| `EndRun` | a cancel or the deadline ends the run |
| `Deploy` | a deploy that changes the code between two calls |
| `StartCleanup` | the cleanup run of the defer rows starts |

## Findings

Each finding was the code as it was. The first two are fixed, and their Broken configuration keeps the old code
as a mutation that fails on the promise it names. The third is still the code.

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
3. `WorkflowAllToolsFindingSweepPause.cfg`, `PauseNotLost`. A person asks to pause a running run. The
   lease of its call runs out; the sweep ends the call as failed and queues the run, and the next claim
   resets pause_requested. The pause is gone. Fix (SweepPauses): the sweep pauses a run that has a pause
   request. [workflowcall](../workflowcall/README.md) has the same finding.

## Bounds

The exhaustive check, `WorkflowAllTools.cfg`: 2 calls, 1 fault (a kill, a lost reply, a repeated save, a
lost lease or an engine timeout), 2 attempts before the dead letter queue, 1 pause request, the cancel,
the deadline and one deploy. One defer, one race of a run step with one retry against an event wait,
one invoke. About 30 million distinct states, about 2 minutes with 4 workers.

3 calls with 2 faults is too large to enumerate (over 25 million states with 13 million still queued),
so the release check runs it as two random walks of 1,000,000 behaviours each, with 3 calls, 2 faults and
2 pause requests:

```sh
cd apps/strait/specs/workflowall-tools
sed -e 's/MaxClaims = 2/MaxClaims = 3/' -e 's/MaxFaults = 1/MaxFaults = 2/' -e 's/Pauses = 1/Pauses = 2/' \
  WorkflowAllToolsFixed.cfg > /tmp/WorkflowAllToolsSimEnds.cfg
sed -e 's/Ends = TRUE/Ends = FALSE/' /tmp/WorkflowAllToolsSimEnds.cfg > /tmp/WorkflowAllToolsSim.cfg
everystate -workers auto -simulate num=1000000 -depth 120 -config /tmp/WorkflowAllToolsSim.cfg WorkflowAllTools.tla
everystate -workers auto -simulate num=1000000 -depth 120 -config /tmp/WorkflowAllToolsSimEnds.cfg WorkflowAllTools.tla
```

A walk picks among the enabled actions at random, and a cancel or the deadline is enabled at every step,
so with them a walk ends after 7 steps on average. The first walk leaves them out and averages 19 steps
(19.5 million states, 3 minutes 16 seconds); the second keeps them for the ends in the middle of a call
(3.5 million states, 35 seconds). Both passed.
Both use the Fixed configuration, so that the open finding does not stop the walk, and every promise is
checked.

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `WorkflowAllTools.cfg` | the code as it is: MetFix and EndLocksAttempt on | holds, 29,884,162 states |
| `WorkflowAllToolsFixed.cfg` | the three fixes on, every promise | holds, 24,590,477 states |
| `WorkflowAllToolsBrokenMetResend.cfg` | met counts by the claim that last saved a row | breaks `NoFalseCodeChange` |
| `WorkflowAllToolsBrokenEndRace.cfg` | the end of a call locks only the run | breaks `ProgressSurvives` |
| `WorkflowAllToolsFindingSweepPause.cfg` | the code as it is | breaks `PauseNotLost` |
| `WorkflowAllToolsBroken.cfg` | no claim check on a save | breaks `NoStaleSave` |
| `WorkflowAllToolsBrokenOwnResult.cfg` | no claim check, and the client goes on with its own result | breaks `SamePast` |
| `WorkflowAllToolsBrokenWinnerUnsaved.cfg` | the winner is not a row | breaks `OneWinner` |
| `WorkflowAllToolsBrokenFromClaim.cfg` | an event wait looks only from the claim on | breaks `EventNotLost` |
| `WorkflowAllToolsBrokenBlindTimer.cfg` | the timeout resolves a wait that is no longer waiting | breaks `EventOnce` |
| `WorkflowAllToolsBrokenPauseFences.cfg` | a pause closes the attempt at once | breaks `PauseKeepsStep` |
| `WorkflowAllToolsBrokenBlindSleep.cfg` | the end of a call does not look at its waits again | breaks `NoLostWake` |
| `WorkflowAllToolsBrokenEarlyCleanup.cfg` | the cleanup run starts beside the last call | breaks `CleanupAlone` |
| `WorkflowAllToolsBrokenChildPerSave.cfg` | each save of the invoke creates a child | breaks `OneChild` |
| `WorkflowAllToolsBrokenLostCancel.cfg` | the end of the parent does not cancel the child | breaks `CancelReachesChild` |

## Left out

`step.all` and `select` are races with other ends and share their rules; one race stands for them. A
code change is one deploy between calls; the journal compare itself is in
[workflowversion](../workflowversion/README.md). The model saves one row a message; max_steps and the
rounds of a group commit are not in it.

## Run

```sh
cd apps/strait/specs
../scripts/check-specs.sh workflowall-tools
```
