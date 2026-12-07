# Row locks of an event wait

## Promise

The transactions that close an event wait of a job run never deadlock each other.

## What each transaction stands for

| Transaction | Code |
|---|---|
| `send` | `store.ReceiveEventAndRequeueRun` |
| `report` | `store.ReceiveSpawnWait` |
| `timeout` | `store.TimeOutEventWait` |

All three take the run's row with `store.lockRun` before they write the wait. A run's own move
locks its row and then closes its waits in the same statement, which is the same order.

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/wait-lock-order
everystate WaitLockOrder.tla                                    # exit 0
everystate -config WaitLockOrderBroken.cfg WaitLockOrder.tla    # exit 11, deadlock
```

`WaitLockOrderBroken.cfg` has the send write the wait before it locks the run.

## Bounds and limits

One run and one wait. The project row lock every transaction takes first is shared, so it is left
out.
