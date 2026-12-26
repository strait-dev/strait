# Row locks of an event wait

## Promise

The transactions that close an event wait of a job run never deadlock each other.

## What each transaction stands for

| Transaction | Code |
|---|---|
| `send` | `TimerDriver.matchEvents`: `store.LockRunsOfEventWaits`, then `store.ReceiveEvents`, then the move of the run, in the transaction of the timer batch |
| `report` | `end_awaited_child`, called by the statement that ends an awaited child |
| `timeout` | `TimerDriver.timeOutWaits`: `store.LockRunsOfEventWaits`, then `store.TimeOutEventWaits`, then the run's move, in the transaction of the timer batch |
| `resume` (same order as `report`, so it is not a fourth process of the model) | `store.ResumeFromReceivedWait` |

All three take the run's row before they write the wait: `send` and `timeout` with `store.LockRunsOfEventWaits`,
`report` in the function. A run's own move locks its row and then closes its waits in the same
statement, which is the same order. `report` takes the parent's counter row before the parent's row;
no other transaction here takes the counter, and [child-counter](../child-counter/README.md) models
the writers that do.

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
