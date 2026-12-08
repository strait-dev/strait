# Resume of a waiting run

## Promise

A finished child queues its parent only through the wait the parent opened for that child, and
only when the parent waits on nothing else. When the last wait closes, the parent is queued. No
path, the reaper's repair included, queues a run that a later start left waiting on something
else.

## What each action stands for

| Action | Code |
|---|---|
| `Finish` | the child's move into a final state |
| `Begin`, `Check`, `Commit` | `store.ReceiveSpawnWait`: lock the parent's row, close the child's own wait, queue the parent when no wait is open |
| `Forget` | the call to `store.ReceiveSpawnWait` that never happens: `tellParent`, `internal/api/sdk_terminal.go`, is the only caller, so a child that the executor, the worker plane or the reaper ends tells nobody, and a process that dies after the child's final commit does not tell either |
| `Send` | the event of a `wait-for-event` call arriving (`store.ReceiveEventAndRequeueRun`), from `POST /v1/events/{key}/send` and from the send by prefix |
| `SendQueue` | the second transaction of a send in two steps, which no code does any more |
| `Lose` | a received wait that queued nobody: what the repair is a backstop for |
| `Claim`, `WaitAgain` | the queued run is claimed and waits again, on another event or snoozed |
| `SweepList` | `store.ListReceivedEventTriggersWithStaleSteps` |
| `SweepQueue` | `store.ResumeFromReceivedWait`, called by `Reaper.reapInconsistentEventTriggers` |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/child-resume
everystate ChildResume.tla                                          # exit 0
everystate -config ChildResumeExternal.cfg ChildResume.tla          # exit 0
everystate -config ChildResumeSweep.cfg ChildResume.tla             # exit 0
everystate -config ChildResumeFindingNoTell.cfg ChildResume.tla     # exit 12, AwaitedEndResumes
everystate -config ChildResumeBroken.cfg ChildResume.tla            # exit 12, NoEarlyResume
everystate -config ChildResumeBrokenNoLock.cfg ChildResume.tla      # exit 12, NotStuck
everystate -config ChildResumeBrokenSweepList.cfg ChildResume.tla   # exit 12, NoEarlyResume
everystate -config ChildResumeBrokenSplitSend.cfg ChildResume.tla   # exit 12, NoEarlyResume
everystate -config ChildResumeBrokenAnyStart.cfg ChildResume.tla    # exit 12, NoEarlyResume
```

`ChildResumeFindingNoTell.cfg` is the code as it is: a parent that awaits a child is queued only when
the child ends through the SDK handlers. The docs promise that for a child that "reports `complete` or
`fail`"; a child that ends any other way leaves the parent waiting until its wait times out. Known
and open for the worker work (decisions log, P3-17 round 6).

The broken configurations remove one guard each:

- `ChildResumeBroken.cfg` queues the parent once every child has finished, whatever it waits on.
- `ChildResumeBrokenNoLock.cfg` does not lock the parent's row. Two children finish at once, each
  sees the other's wait still open, and neither queues the parent.
- `ChildResumeBrokenSweepList.cfg` repairs on what the list saw. Two passes list the same wait,
  one queues the run, it is claimed and waits again, and the other queues it a second time.
- `ChildResumeBrokenSplitSend.cfg` marks the wait and queues the run in two transactions. The
  repair queues it in between, and the send queues the next wait away.
- `ChildResumeBrokenAnyStart.cfg` repairs a received wait on a run a later start left waiting.

## Bounds and limits

Three children, two of them awaited, with and without one external wait. The repair
configurations have no children, two repair passes and two starts. The child's end and the
transaction that follows it are separate steps, and a crash between them is not repaired by this
path. Wait expiry is in [spawn-wait](../spawn-wait/README.md), and the order of the row locks in
[wait-lock-order](../wait-lock-order/README.md).

## Run moves

`RunMovesLegal` checks every step of the run state against the move table of `internal/domain`, taken from [RunFSM](../common/README.md). `parent` takes the real states `waiting`, `queued` and `running`.
