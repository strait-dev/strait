# The winner of a select or race

`step.select` and `step.race`: branches end in any order while calls crash and replay. Each branch holds one step with the
same name. The model came before the code (P5-18). Ticket P5-23 fills in the Go names.

## Promises

1. Customer code never sees two winners for one select (`OneWinner`).
2. A branch never gets the saved result of another branch (`OwnResult`).
3. The winner is a branch that ended (`WinnerEnded`).

## Rules the code must follow

1. **The winner is a step of its own**, saved before the select returns. The client goes on with the winner the server
   answers, also when it sent another one.
2. **A step's key holds its branch path**, and the counter counts inside one branch. The unique key of the journal is
   `(run_id, branch path, name, counter)`. The table in `schema.md` has no branch path yet.
3. **Saving the winner closes the waits of the losers** in the same transaction, or a loser can take an event that a later
   wait needs. [workflowwait](../workflowwait/README.md) proves this one.

## What each action stands for

| Action | Code to write |
|---|---|
| `Call`, `Crash` | a call starts, or dies at any point |
| `Branch` | a branch reaches its step: the saved row answers, or the step runs and is saved |
| `Choose` | the select returns: the save of the winner, or the read of the saved one |

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `WorkflowSelect.cfg` | the design: 3 branches, 3 calls | holds, 353 states |
| `WorkflowSelectBroken.cfg` | each call picks the winner from the results it sees | breaks `OneWinner` |
| `WorkflowSelectBrokenCounterKeys.cfg` | one counter for the run | breaks `OwnResult` |

There is no Live configuration: a select that nobody answers ends with the run's deadline, see
[workflowcall](../workflowcall/README.md) and [workflowwait](../workflowwait/README.md).

## Run

```sh
cd apps/strait
scripts/check-specs.sh workflowselect
```
