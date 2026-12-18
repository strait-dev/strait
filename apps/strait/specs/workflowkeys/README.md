# The keys of steps in nested branches

`step.all` and `step.select` inside each other: branches start and run in any order, steps and groups share names, and
calls die and replay from the beginning. Every call must give each step the key the first call gave it.

The key itself is branch path, name and counter, hashed (`workflowclient.Key`, `workflows.KeyText`). The model keeps the three parts and leaves out the hash.

## Promises

1. Two steps never share a key (`NoClash`).
2. A step has the same key in every call, whatever order its branches ran in (`KeyStable`).

## Rules the code must follow

1. **Counters live in the branch.** The counter of a name counts the steps with that name in one branch, and the counter of
   a group the groups with that name in one branch. A branch runs its own code in order, so its counters do not depend on
   the other branches. One counter for the run gives a step another number when a neighbor ran first.
2. **A segment of the path has the counter of its group**: `<group name>:<counter of the group>:<label>`. Two groups with
   one name in one branch then give their branches different paths. Without it the branch `0` of the second group has
   the path of the branch `0` of the first, and their steps share keys.
3. **The label is the item**: its index in a list, its key in an object. The order in which the branches started, or
   ended, changes from one call to the next.

The escape of `%`, `/` and `:` in a name or a label is not in the model: the vectors of `protocol/workflow/v1/testdata`
check it.

## What each action stands for

| Action | Code |
|---|---|
| `Call`, `Stop` | a call replays the function from the beginning (`workflowclient.Execute`); it ends or dies at any point |
| `DoStep` | a branch reaches a step and computes its key: `workflowclient.Context.next`, `callState.stepKey` |
| `Enter`, `Leave` | a branch reaches a group and takes its counter; the group returns when every branch is done: `workflowclient.Context.runGroup` |
| `Start` | a branch of a group starts, with the path of its parent and one segment more: `groupRun.runBranch`, `groupRun.children`; the server builds the same path with `workflows.ChildBranch` |

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `WorkflowKeys.cfg` | a step `x`, then two groups `g` in a row, the first with a group `g` in each branch; 2 calls | holds, 4,753 states |
| `WorkflowKeysBroken.cfg` | one counter of each name for the run | breaks `KeyStable` |
| `WorkflowKeysBrokenNoGroupCounter.cfg` | the path has no counter of the group | breaks `NoClash` |
| `WorkflowKeysBrokenStartOrder.cfg` | the label is the order in which the branches started | breaks `KeyStable` |

## Left out

The results of the steps and the waits: [workflowselect](../workflowselect/README.md) shows that a step gets the row of
its own key, and [workflowall](../workflowall/README.md) the limit and the order of the results. The shape here is
checked in full; a deeper one is the same rule again, and runs with `-simulate` if it is ever needed.

## Run

```sh
cd apps/strait
scripts/check-specs.sh workflowkeys
```
