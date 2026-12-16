# Code that changes under a workflow run

A run replays its journal against the code of its version, while new versions are deployed and old ones stop answering:
the mismatch check, `step.patched`, the `hold` policy, and the replay of a dead letter.

The model came before the code (P5-18) and is checked against the code of P5-24 (branch v2-p5-wf-versions, 3c70daab2).
The Go names below live on that branch, so they are written without code marks until it merges.

## Promises

1. A change of the code is found before any new step runs (`FoundBeforeSave`), and a run completes only when the code met
   every saved step (`CompleteFits`).
2. Code that fits is never called changed (`NoFalseAlarm`), and a change is not tried again: the run is in the dead letter
   queue at once (`ChangeNotRetried`).
3. `step.patched` gives one answer in the life of a run (`PatchStays`).
4. A version that is gone ends no run (`GoneLosesNoRun`), with `hold` too, and the run goes on later (`Ends`).
5. A request to replay a dead letter makes one new run (`OneReplay`), and the old run stays as it is (`OldRunStays`).
6. A run is pinned only to a version registered for its workflow (`PinIsRegistered`). When the endpoint names a version
   nobody registered, the pin stays and the run is called again after 1 s, doubling to 60 s (protocol rule 19).
7. A pause by a person ends only by a person (`PersonPauseStays`): a registration releases only the runs that `hold`
   paused. The code broke this one until a resume by hand cleared `version_held` (rule 9); see Findings.

## Rules the code must follow

1. **Compare before the first new step, not only at the end.** The client replays until every branch is done or stands before
   new work. It starts none of the new work before that. Then it compares the saved rows it met with all rows of the journal. One that it
   did not meet ends the call with `code_changed`. The first save of a call carries the number of rows it met, and the server refuses
   it with `code_changed` when the number differs from the journal the call was sent.
2. **Compare again at the end of the function.** Code that became shorter has no new step, and would complete.
3. **A saved winner stands for its whole race.** A replay does not run the losers, so their rows are never met. The client and
   the server count every row under the path of a decided `select`, `race` or failed `failFast` all as met. Without this rule every
   run with a race ends `code_changed` at its next replay.
4. A row matches by branch path, name, counter **and kind**.
5. **`step.patched` answers:** marker saved, `yes`. No marker, and a row of the journal lies after this point in **its own branch
   path**: `no`. Else save the marker, then `yes`. The "no" needs no row, because rows never go away. Rows of other branches do
   not count: what is met there depends on the order the branches run in.
6. `code_changed` ends the run `dead_letter` at once: no retry, no timer, no cleanup run.
7. **`version_gone` is an answer, not a failed call.** It does not count as a call that saved nothing, and it changes no try.
   With the default policy the run moves to the version that is current now and is queued. With `hold` it is `paused` with a
   reason, and an alert goes out. The run is released by hand or by a registration that brings the version back.
9. **A resume by hand clears `version_held`.** Otherwise the flag outlives the pause it marked.
8. **A replay has a key**: the new run is unique for the old run and the request. The old run is never written.

## Where the design was not complete

- design.md compares the number of saved steps "at the end". A changed workflow would run new steps, with their
  side effects, before that. The promise in specs.md needs rule 1.
- Rule 3 is new.
- The plan does not say what state a held run has. `paused` needs no new state and no new move.

## What each action stands for

| Action | Code to write |
|---|---|
| `Claim`, `Crash`, `Complete` | the call of the run, see [workflowcall](../workflowcall/README.md) |
| `SaveStep`, `CodeChanged` | the first or a later save of a call (store.SaveWorkflowSteps), and the end with `code_changed` (store.EndWorkflowCall) |
| `Deploy` | a new version answers; it may not be registered yet |
| `Gone` | the end of a call with `version_gone`: store.applyWorkflowVersionGone, one statement (workflowVersionGoneSQL) that pins the run to the named version when it is registered and is not its own, counts versions_gone on the attempt, sets version_held, and writes the alert of a hold. The endpoint names a version that answers, the version of the run itself, or `Unknown` (0), a version no deploy made; with the last two the pin stays |
| `Register(v)` | a registration of version v: store.ReleaseHeldWorkflowRuns, which locks the paused runs of v with version_held (workflowHeldRunsSQL), clears the flag (workflowReleaseAttemptSQL), queues them (workflowResumeQueuedSQL) and sends their ready events in the same transaction. It does so in batches until one comes back short; the model has one run, so one batch, and [workflowrelease](../workflowrelease/README.md) follows the batches |
| `Release`, `PersonPause` | a resume by a person (store.ResumeWorkflowRun, which clears version_held with workflowResumeUnholdSQL) or a pause by a person (store.PauseWorkflowRun) |
| `Replay` | the request to replay a dead letter, sent once or twice |

`Walk` is the replay of the client. It is one function of the code and the journal, as the code of a workflow has to be.

## Configurations

| Configuration | Codes or mutation | Result |
|---|---|---|
| `WorkflowVersion.cfg` | a step gets another name | holds, 1,037 states |
| `WorkflowVersionSame.cfg` | a deploy without a change | holds, never `dead_letter` |
| `WorkflowVersionPatched.cfg`, `WorkflowVersionLive.cfg` | the change is behind `step.patched` | hold |
| `WorkflowVersionShorter.cfg` | the code ends earlier | holds |
| `WorkflowVersionHold.cfg`, `WorkflowVersionLiveHold.cfg` | with `hold` | hold, 1,874 states |
| `WorkflowVersionBrokenHeldPause.cfg` | with `hold`, a resume by hand keeps `version_held` | breaks `PersonPauseStays` |
| `WorkflowVersionBrokenPinUnregistered.cfg` | `version_gone` pins to the named version, registered or not | breaks `PinIsRegistered` |
| `WorkflowVersionBroken.cfg` | the check is only at the end | breaks `FoundBeforeSave` |
| `WorkflowVersionBrokenNoEndCheck.cfg` | no check at the end | breaks `CompleteFits` |
| `WorkflowVersionBrokenLosers.cfg` | the rows of losers count as not met | breaks `NoFalseAlarm` |
| `WorkflowVersionBrokenNoMarker.cfg` | a "yes" is not saved | breaks `PatchStays` |
| `WorkflowVersionBrokenGoneCounts.cfg` | a version that is gone counts as an empty call | breaks `GoneLosesNoRun` |
| `WorkflowVersionBrokenReplay.cfg` | a replay has no key | breaks `OneReplay` |
| `WorkflowVersionBrokenChangeRetried.cfg` | `code_changed` counts as a failed call and the run is queued again | breaks `ChangeNotRetried` |
| `WorkflowVersionBrokenReplayOld.cfg` | a replay queues the old run again | breaks `OldRunStays` |

## Findings

Fixed. `WorkflowVersionBrokenHeldPause.cfg` was the finding `WorkflowVersionFindingHeldPause.cfg`. In the code's
words: version 2 is deployed and version 1 no longer answers. The run pinned to version 1 is claimed and its call ends
with `version_gone`; with `hold`, the run is paused and its attempt gets version_held. A person resumes it: the run is
queued and version_held stays. A person pauses it again. The endpoint of version 1 registers again, and
ReleaseHeldWorkflowRuns finds the run paused with version_held on its attempt and queues it: the pause of the person is
gone. The fix clears version_held in the resume (rule 9), and every other configuration has `ClearHeld = TRUE`. The
test `TestConform_WorkflowVersionGone` records this run against `WorkflowVersionHold.cfg`.

## Bounds

Two versions (three with `Patched`), one race of two branches, one patch, two faults (crashes and pauses by a person),
two calls that save nothing, two replay requests. Every config checks all reachable states.

## Left out

Two versions, one race, one patch. A patch inside a branch (rule 5) and steps that swap places are not modeled.

## Run

```sh
cd apps/strait
scripts/check-specs.sh workflowversion
```
