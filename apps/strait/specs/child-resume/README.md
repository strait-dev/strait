# Resume by a finished child

## Promise

A finished child queues its parent only through the wait the parent opened for that child, and
only when the parent waits on nothing else. When the last wait closes, the parent is queued.

## What each action stands for

| Action | Code |
|---|---|
| `Finish` | the child's move into a final state |
| `Begin`, `Check`, `Commit` | `store.ReceiveSpawnWait`: lock the parent's row, close the child's own wait, queue the parent when no wait is open |
| `Event` | the event of a `wait-for-event` call arriving (`store.RequeueWaitingRun`) |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/child-resume
everystate ChildResume.tla                                          # exit 0
everystate -config ChildResumeExternal.cfg ChildResume.tla          # exit 0
everystate -config ChildResumeBroken.cfg ChildResume.tla            # exit 12, OnlyItsOwnWait
everystate -config ChildResumeBrokenNoLock.cfg ChildResume.tla      # exit 12, NotStuck
```

The broken configurations remove one guard each:

- `ChildResumeBroken.cfg` queues the parent once every child has finished, whatever it waits on.
- `ChildResumeBrokenNoLock.cfg` does not lock the parent's row. Two children finish at once, each
  sees the other's wait still open, and neither queues the parent.

## Bounds and limits

Three children, two of them awaited, with and without one external wait. The child's end and the
transaction that follows it are separate steps, and a crash between them is not repaired by this
path. Wait expiry is in [spawn-wait](../spawn-wait/README.md).
