# The branches of step.all

`step.all` runs a function over items, each in a branch of its own, with a limit on the branches under way and with or
without `failFast`. Calls die and replay at any point.

## Promises

1. The result of a branch is saved once (`SavedOnce`).
2. Never more branches under way than the limit, over all calls, with the branches that sleep (`NeverAboveLimit`).
3. With `failFast`, no new branch starts after a failure is saved, also in a later call (`NoStartAfterFailure`).
4. Customer code sees one outcome with one list of results in every call (`OneOutcome`).
5. Every `step.all` ends (`Ends`).

## Rules the code must follow

1. **The outcome of a `failFast` all is a step of its own**, as the winner of a race is: `failed` with the branch that
   failed. It is saved before the code sees the error, and the client uses the one the server answers. Without it, two
   branches that both failed give the code one error in the first call and the other one in the replay.
2. **Read the whole journal of the all first.** With `failFast` and a saved failure, a replay starts no branch and returns that failure, also
   when the failed branch comes after one that has no row.
3. **A branch holds its place until it ends.** A branch that sleeps, or waits for its next try, counts against the limit, in every later call.
4. **Reach the items in order**, and start a branch only when all before it were reached. A replay then gives the places to
   the branches that were under way before.
5. **Results are in the order of the items**, not in the order the branches ended.
6. A branch that still runs when the all fails may save its result later. That row changes nothing.
7. The key of a step holds the path of its branch: see [workflowselect](../workflowselect/README.md).

## Where the design was not complete

Rule 6 of design.md saves the winner of a select or race only. `failFast` has the same problem and needs the same step (rule 1).

## What each action stands for

| Action | Code |
|---|---|
| `Call`, `Suspend`, `Crash`, `Finish` | the call of the run |
| `Reach`, `Hear` | the client comes to the next item (`workflowclient.Context.runGroup`, `Context.takeSlots`); a live call hears that a wait is over (`callState.applyReply`) |
| `Save`, `ReplyLost` | the save of a branch's step (`workflows.Saver.Save`), and one whose reply is lost |
| `Wake` | the wait of a branch is over: `store.Queries.ResolveWorkflowWaits` |
| `Return` | `step.all` returns or throws, with its outcome saved: `workflowclient.Context.All`, `groupRun.saveDecision` |

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `WorkflowAll.cfg`, `WorkflowAllLive.cfg` | `failFast`: 4 items, limit 2, two may fail, one sleeps, 2 faults | hold, 1,552 states |
| `WorkflowAllKeepGoing.cfg`, `WorkflowAllLiveKeepGoing.cfg` | without `failFast` | hold, 2,108 states |
| `WorkflowAllBroken.cfg` | a repeated save replaces the row | breaks `SavedOnce` |
| `WorkflowAllBrokenFreeSlot.cfg` | a branch that sleeps frees its place | breaks `NeverAboveLimit` |
| `WorkflowAllBrokenInOrder.cfg` | a replay knows only the failures it has passed | breaks `NoStartAfterFailure` |
| `WorkflowAllBrokenNoOutcome.cfg` | the outcome is not saved | breaks `OneOutcome` |
| `WorkflowAllBrokenEndOrder.cfg` | results in the order the branches ended | breaks `OneOutcome` |

## Left out

Branches inside branches (row 12 of the plan's table) need no model of the order: the path makes their keys. Branches with
several steps, and a cancel of the run, are not modeled.

## Run

```sh
cd apps/strait
scripts/check-specs.sh workflowall
```
