# Child counter

One parent run, the children it spawns, the event wait it opens for each one it awaits, and the
counter of those waits that queues it when the last one closes, under concurrent child ends, a
parent that also waits for an event, and a crash.

```sh
cd apps/strait
everystate -config specs/child-counter/ChildCounter.cfg specs/child-counter/ChildCounter.tla
```

## Promises

1. While a parent waits for children, the counter is the number of those waits still open,
   however many children end at once.
2. A parent that waited for children is never left waiting for nothing, crash or not.
3. A child queues its parent only when no other child is awaited and no event wait is open.
4. The end of a child, a spawn and a move of the parent cannot deadlock on the counter, the
   parent row and the wait. The statement that ends a child locks the counter before the child it
   moves and the parent row, as the spawn does, and does so before it writes
   (`runChildEndCounters`, `runChildEndLocks`).

## What each action stands for

| Action | Code |
|---|---|
| `SpawnFirst`, `SpawnSecond` | the counter lock in `store.CountChildRunsForUpdate`, then `store.HoldRunClaim`, both in `Server.createChildRun` |
| `SpawnRefused` | `HoldRunClaim` refusing a parent that moved on |
| `SpawnCommit` | the commit of `createChildRun`: the child, and when awaited the parent's move to `waiting`, `store.CreateEventTrigger` and `store.AwaitRunChild` |
| `EndStart`, `EndBegin`, `EndCommit` | the one statement that ends a child, in every path: its snapshot (`child_ended` in `store.RunMoveEffects`), then the counter lock, the parent lock, the wait and the resume in the `end_awaited_child` function it calls |
| `OtherLock`, `OtherResume` | any other move of the parent, which closes its waits (`runWaitCloseEffect`) |
| `Claim`, `WaitForEvent` | a claim of the parent, and the SDK `wait-for-event` call |
| `Crash` | the process dies and Postgres rolls back what had not committed |

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `ChildCounter.cfg` | none | passes |
| `ChildCounterBroken.cfg` | the parent is resumed after the child's end commits | a crash between the two strands the parent |
| `ChildCounterBrokenUnlockedDecrement.cfg` | the counter is read and written in two steps | a parent is queued with a child still awaited |
| `ChildCounterBrokenAnyWait.cfg` | the open event waits are not looked at | a child ends a wait for an event |
| `ChildCounterBrokenStaleCount.cfg` | a new wait adds to the count an earlier wait left | the counter overstates the open waits |
| `ChildCounterBrokenParentFirst.cfg` | a spawn locks the parent row before the counter | a spawn and the end of a child deadlock |
| `ChildCounterBrokenWaitFirst.cfg` | the end of a child locks its wait before the parent row | a move of the parent and the end of a child deadlock |

The model takes the test for an event wait from the snapshot of the ending statement. The function
reads it later, when it already holds the parent row, which sees no less: only a running run opens
such a wait, and a parent that ran since has no wait of this child left to close.

The count comes from a row, not from the waits themselves, so the end of a child reads one row
however many siblings it has.

## Bounds and limits

Three children and a parent that changes claim at most five times. One parent: a child that has
children of its own is a parent of its own counter, and nothing is modelled across two levels. A
bulk statement that moves a parent and its child together is the subject of `specs/lockorder`
(`EndLocksParentFirst`): the end of a child takes the counter first, and a bulk statement the
parent and the runs it moves together, by run id, so that none waits for a bulk move of both. The expiry or
cancellation of one child's wait moves the parent in the code, which `OtherResume` stands for. Row
level security is left out: an end made in a request scoped to the child's project, such as a
cancel through the public API, cannot move a parent in another project, which then waits until its
wait expires. The SDK, the executor and the reaper set no project scope, and resume it.
