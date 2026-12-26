# The locks around the waits of workflow runs

Saves, opens of waits, the insert of an event, the wakes it causes, timers, the end of a call and a cancel take locks of
the same two runs. Each transaction takes its locks one at a time. A shared lock also waits behind a transaction that
stands in the queue for the same lock alone, as in Postgres.

## Promises

1. No set of transactions waits in a circle (`NoDeadlock`).
2. Every transaction ends (`AllEnd`).

## Rules the code must follow

1. **One order for all:** event keys, then runs by id, then `run_attempts` by run, then waits, then journal rows.
2. **The open of a wait takes the key first**, then the run, then the attempt. It is not a plain save: it runs in a
   transaction of its own, never in a group of plain saves. A group would hold the attempts of other runs while it waits for a key.
3. A message that opens several waits takes all keys first, sorted by the number the lock uses. Equal numbers are taken once.
4. A block of runs is locked in the order of the run ids, whatever order its waits were found in. `FOR UPDATE` needs an
   `ORDER BY` on the id for that.
5. The insert of an event may wake its runs in the same transaction when they fit in one block. With more runs, the wakes
   run after the commit, so the key is free again.
6. A plain save takes the attempt and the journal only, in the order of the run ids.

## Where the design was wrong

Section 6 of design.md says a save takes only the attempt and the journal, and section 4 says an open takes the lock of the
event key. Together they deadlock: the open holds the attempt and waits for the key, the event holds the key and waits for
the run, and a cancel holds the run and waits for the attempt. `WorkflowWaitLocksBroken.cfg` shows it.

## What each action stands for

| Action | Code |
|---|---|
| `Ask`, `Get` | a statement asks for the next lock of its transaction, and has it |
| `End` | the commit, or the rollback of a process that died |

`Plan` names the transactions: `saves` (a group of plain saves), `open1` and `open2`, `event` (the insert), `match` (the runs
an event or the due timers wake) and `cancel` (the same locks as the end of a call).

| Plan | Code |
|---|---|
| `saves` | `store.Queries.SaveWorkflowSteps` |
| `open1`, `open2` | `store.Queries.OpenWorkflowWaits`: `holdWorkflowEventKeys`, `lockWorkflowWaitRun`, then the waits and the journal rows |
| `event` | `store.Queries.SendKeyEvent`, `AddressEvent` and `SendPrefixEvents` |
| `match` | `fireWaitTimers` in `internal/workflows`: `store.Queries.PassWorkflowEventKeys`, `LockWorkflowRuns`, `ResolveWorkflowWaits` |
| `cancel` | `store.Queries.CancelWorkflowRun` and `EndWorkflowCall` |

## Configurations

| Configuration | Plan | Result |
|---|---|---|
| `WorkflowWaitLocks.cfg`, `WorkflowWaitLocksLive.cfg` | the rules | hold, 118,590 states |
| `WorkflowWaitLocksOneCommit.cfg` | the event wakes its runs in its own transaction | holds, 259,055 states |
| `WorkflowWaitLocksBroken.cfg` | design.md: the open takes the attempt, then the key | breaks `NoDeadlock` |
| `WorkflowWaitLocksBrokenUnsorted.cfg` | a block of runs in the order the waits were found | breaks `NoDeadlock` |
| `WorkflowWaitLocksBrokenTwoKeys.cfg` | one message takes two keys in its own order | breaks `NoDeadlock` |

## Left out

No transaction locks a parent and its child run, see [workflowwait](../workflowwait/README.md), so the plans have none that does.

## Run

```sh
cd apps/strait
scripts/check-specs.sh workflowwaitlocks
```
