# The waits of a workflow run

`step.sleep`, `step.waitForEvent`, `step.invoke`, several of them at once, and a `step.select` over them, in one run.
Events arrive, timers fire and child runs end in other processes, while calls open waits, end and die.

The insert of an event takes no lock (the match waits for openings instead), the child of an invoke starts in a later
transaction, and the sweep of events and the branches of a race are in the model. The order of the locks has a model of
its own, [workflowwaitlocks](../workflowwaitlocks/README.md).

## Promises

1. An event stored after the run was created is never missed, also while the run is still queued, and before, during
   or after the opening of its wait (`NoEventMissed`). One stored earlier is never taken (`NoOldEvent`).
2. A run uses each event once (`EventOnce`), and a wait takes the oldest one it can (`OldestFirst`).
3. A wait has one result and it never changes (`ResultStays`). A timeout never beats an event that was stored before it
   (`EventBeatsTimeout`).
4. No sleep and no timeout ends early by the database clock (`NeverEarly`).
5. A run sleeps only when it heard every result and a wait is open (`SleepsOnlyBlocked`). Two results make one call, and no
   call starts for nothing (`NoIdleCall`).
6. A select has one result, and its other waits take nothing after it (`OneResult`).
7. One child run for each step, also after a kill (`OneChild`). A cancel reaches the child (`CancelReachesChild`).
   The child of an invoke in a branch that lost does not go on running: its cancel is asked for (`LostChildStopped`).
   A run that ends by any move has no open wait (`EndClosesWaits`), and the cancel of its children finds each child
   (`CancelFindsChild`).
8. A wait of a branch that lost takes no event (`LostTakesNothing`), and the sweep deletes no event an open run is owed
   (`NoEventMissed`).
9. Every run ends (`Ends`), and `runs.state` takes only legal moves (`RunMovesLegal`).

## Rules the code must follow

**Opening a wait** is one transaction, in this order:

1. Take the lock of the event key, **shared**: `pg_advisory_xact_lock_shared` on a hash of project, environment and key.
2. Lock the run's row, then the open `run_attempts` row, and check the claim as a save does.
3. In a **new statement**, look for the oldest event with this key, stored after `runs.created_at`, that fits the filter and
   that no wait of this run has used. A statement that takes the lock and reads the events at once reads a snapshot from
   before the lock, and misses the event it waited for. So the open of an event wait cannot be one statement.
4. Insert the wait and the journal row: `waiting`, or `completed` with the event. A child run is created here too. The due time
   is `now()` of the database plus the length, computed once. A due time in the past completes the step here.

**Storing an event** is one statement that inserts the event with `received_at = clock_timestamp()` and its
`workflow_event` timer, the mark that its waits were not looked at (`SendKeyEvent`). It takes no lock: the time of an
event is the clock of its insert, and two inserts may commit in the other order. "Oldest" is by `received_at`, among the
events that committed; an event counts for a run when `received_at >= runs.created_at`.

**Matching** comes after that commit, in blocks of 500 runs:

5. First wait until no opening on the key is under way (`PassWorkflowEventKeys` takes the key alone and gives it back
   at once). Then read the open waits of the key, lock their runs by id, and read waits and events again in a new statement. Then pair open
   waits and unused events **from the oldest of each**, whichever event caused the match.
6. Clear the mark in the transaction of the last block. A sweep repeats an event whose mark is still there.
7. `run_waits` has a unique index on `(run_id, matched_event_id)`. It is a second guard. The lock of the run is the first.

**A result** (event, timer, child) is one transaction that holds the run's row:

8. Update the wait `WHERE state = 'open'`, write the journal row, and move the run `waiting` to `queued`. If the wait is not open
   any more, do nothing.
9. The first result of a select closes the other waits of that select in the same transaction. So each wait row has the
   key of its select. A wait of a select that has its result already is closed at its opening. A batch that decides a
   select gives its other waits no event: the result would be dropped, and the event with it, while another wait of the
   run needs it (`BatchDecides`).
10. A timeout of an event wait looks for a stored event first, as in step 5, and takes it.
11. A timer is due when `due_at <= now()` in the statement, never by the clock of the engine.
12. The end of a child is told to the parent in a later transaction, which a sweep repeats.

**The end of a call**:

13. The client sends the waits it is blocked on. Under the lock of the run, the server queues the run if **one of these** has a
    result, and else sets it `waiting`. "Any wait of the run has a result" is the wrong question: one finished
    wait would then start calls for ever.

A **cancel** locks the run and its attempt, and closes its waits in the same transaction. Its child runs are canceled after
the commit, and a sweep repeats that after a kill. The cancel locks the children, reads their states under the locks and
moves each from the state it read (`CancelLocks`): its timer is spent once, so a child that was claimed between a read
without the lock and the move would run on. No transaction ever locks a parent and its child: their ids
have no fixed order, because two processes make them.

**Any other end** of a run (`store.MoveRuns`: a call that fails, the lease sweep to the dead letter queue, a timeout)
closes the open waits of the run in the statement of the move and writes its `workflow_cancel_children` timer. The
timer (`LockWorkflowChildrenToCancel`) reads the children of the closed waits only, so a wait left open keeps its child
running. The save that decides a race closes the waits of the lost branches and writes the same timer.

## Where the design was wrong or not complete

- **Rule 9 is new.** In design.md the client saves the winner and the losers stay open until then. After
  `select({approved: event X, timeout})` ends with the timeout, an event X that arrives before the winner is saved is
  taken by the losing wait. A later `waitForEvent(X)` then never gets it.
- **"Started" was the first claim.** An event that arrives after the trigger, while the run stands in the queue, was then
  ignored (founder decision 6 and WFL-084), and the run could wait for ever. Section 8 of design.md now counts from
  `runs.created_at`, and so does the model (`FromCreate`). `WorkflowWaitBrokenFromClaim.cfg` shows the old rule fail.
- **Events are deleted after 7 to 30 days**, and a run may sleep for 30 days before it opens its wait. An event that
  an open run may still take must not be deleted, or the promise needs an end date in the docs.
- **One statement for a save** holds for plain steps only. Opening an event wait needs three.

## What each action stands for

| Action | Code |
|---|---|
| `Create` | the insert of the run, which sets `created_at` |
| `Claim`, `Hear`, `Suspend`, `Complete`, `Crash` | the call of a run, see [workflowcall](../workflowcall/README.md); a crash also rolls back an open transaction |
| `OpenAsk`, `OpenLock`, `OpenCommit` | the transaction that opens a wait: it starts, has its locks, commits |
| `EventLock`, `EventCommit` | the insert of an event (`SendKeyEvent`, `AddressEvent`, `SendPrefixEvents`) and its commit |
| `Match`, `MatchLost` | `fireWaitTimers` for a `workflow_event` timer: `PassWorkflowEventKeys`, `NextWorkflowEventWaits`, `LockWorkflowRuns`, `CloseLostWorkflowWaits`, the pairing, `ResolveWorkflowWaits`; and its process that dies |
| `MatchAll` | the same batch when it holds the timers of several events: `eventPairing` gives each open wait its event, and skips the waits of a step it decided |
| `StartKid` | the `workflow_invoke` timer: `store.StartWorkflowChild` under the lock of the run, with the child id the opening fixed |
| `Lose` | the save of a race or a failed all that another branch decided (`workflowBranchCloseCTE`), with the close of the wait rows by `CloseLostWorkflowWaits` before any result; with the fix it writes the `workflow_cancel_children` timer |
| `Sweep` | `store.SweepRetainedEvents` |
| `Pick`, `Fire` | a timer leader reads the due timers, and resolves one; an old leader can be late |
| `ChildEnds`, `Tell` | the child run ends, and its parent is told |
| `Cancel`, `CancelChild` | the cancel, and its later transaction for each child |
| `EndMove(to)` | an end of the run by `store.MoveRuns` to `completed`, `failed`, `timed_out` or `dead_letter`, which closes its open waits and writes the `workflow_cancel_children` timer (`asked`) |
| `ChildTurns(w)` | a worker claims the child, or the child waits or is tried again and goes back to the queue |
| `CancelRead(w)`, `CancelMove(w)` | the cancel with no lock on the child: it reads the state, and the move from that state is refused when the child moved. Only in `WorkflowWaitBrokenCancelConflict.cfg` |
| `CancelFire(w)` | the `workflow_cancel_children` timer: `LockWorkflowChildrenToCancel` and the cancel of the child of a closed wait |
| `Tick` | the database clock |

## Configurations

| Configuration | Shape or mutation | Result |
|---|---|---|
| `WorkflowWait.cfg` | an event wait, then one with a timeout, beside a sleep; 2 events | holds, 229,851 states |
| `WorkflowWaitMixed.cfg` | an event wait, a sleep and a child at once | holds, 4,006,167 states |
| `WorkflowWaitPair.cfg` | two waits at once on one key | holds, 244,439 states |
| `WorkflowWaitSelect.cfg` | a select of an event and a timeout, then a wait for the same event | holds, 87,319 states |
| `WorkflowWaitBatch.cfg` | a select of two event waits beside a third event wait, and one batch may take both events | holds, 65,479 states |
| `WorkflowWaitBrokenBatchLoser.cfg` | a losing wait of a select takes an event in the batch that decides the select | breaks `NoEventMissed` |
| `WorkflowWaitRace.cfg` | an event wait and an invoke, each in a branch another branch may win, with the fix that cancels the child | holds, 590,737 states |
| `WorkflowWaitBrokenLostChild.cfg` | the save of a race asks for no cancel | breaks `LostChildStopped` |
| `WorkflowWaitEnd.cfg` | an event wait, a sleep and a child at once; the run may end by any move | holds, 625,041 states |
| `WorkflowWaitBrokenOpenAtEnd.cfg` | an end leaves the waits open | breaks `EndClosesWaits` |
| `WorkflowWaitBrokenMissedChild.cfg` | the same mutation: the cancel of the children misses the child of the open wait | breaks `CancelFindsChild` |
| `WorkflowWaitBrokenLostEvent.cfg` | a wait of a lost branch opens as any other | breaks `LostTakesNothing` |
| `WorkflowWaitBrokenEarlySweep.cfg` | the sweep deletes events by their age alone | breaks `NoEventMissed` |
| `WorkflowWaitLive.cfg`, `WorkflowWaitLiveMixed.cfg` | the first two, with every loop fair | every run ends |
| `WorkflowWaitLiveCancel.cfg` | with a cancel | the cancel reaches the child |
| `WorkflowWaitLiveClaim.cfg` | one child that is claimed and queued again while the parent is canceled | the cancel reaches the child, 924 states |
| `WorkflowWaitBrokenCancelConflict.cfg` | the cancel reads the child without its lock | breaks `CancelReachesChild` |
| `WorkflowWaitBroken.cfg` | the match does not wait for openings on the key | breaks `NoEventMissed` |
| `WorkflowWaitBrokenFromClaim.cfg` | events count from the first claim, not from the creation of the run | breaks `NoEventMissed` |
| `WorkflowWaitBrokenAnyEvent.cfg` | a wait takes any event of its key, also one stored before the run | breaks `NoOldEvent` |
| `WorkflowWaitBrokenStaleRead.cfg` | the lock and the read of the events are one statement | breaks `NoEventMissed` |
| `WorkflowWaitBrokenLostMatch.cfg` | a stored event has no mark | breaks `NoEventMissed` |
| `WorkflowWaitBrokenNoRunLock.cfg` | an open does not lock the run | breaks `EventOnce` |
| `WorkflowWaitBrokenOwnEvent.cfg` | a match gives the event that caused it | breaks `OldestFirst` |
| `WorkflowWaitBrokenBlindTimeout.cfg` | a timeout does not look for an event | breaks `EventBeatsTimeout` |
| `WorkflowWaitBrokenOldLeader.cfg` | a timer does not check that the wait is open | breaks `ResultStays` |
| `WorkflowWaitBrokenOwnClock.cfg` | a leader uses a clock that is ahead | breaks `NeverEarly` |
| `WorkflowWaitBrokenOpenLosers.cfg` | the losers of a select stay open | breaks `OneResult` |
| `WorkflowWaitBrokenAnyResult.cfg` | the end of a call asks for any result | breaks `NoIdleCall` |
| `WorkflowWaitBrokenBlindSleep.cfg` | the end of a call does not look | breaks `SleepsOnlyBlocked` |
| `WorkflowWaitBrokenLostCancel.cfg` | nothing repeats the cancel of a child | breaks `CancelReachesChild` |
| `WorkflowWaitBrokenChildFirst.cfg` | the child is created before the transaction of its wait commits | breaks `OneChild` |

## Finding of I2, fixed

`WorkflowWaitBrokenLostChild.cfg` was this finding: a run invokes a child inside a branch of a race, the child starts, and another branch
wins. The save of the race fails the journal row of the invoke, but nothing cancels its child: the wait row is closed only
by a later transaction of the run's waits, and none is due. The child runs to its own end. The fix is in the code: the save
that decides the group closes the wait and writes the timer that cancels the child in the same statement
(`LostCancelsChild`, then `CancelFire`).

## Left out

One run, one event key, at most three waits, two events and one crash. Retention is not timed: the sweep may come at
any moment. Filters, a pause, the deadline of the run and steps
between the waits are not modeled. The clock moves only while an open wait has a due time ahead.

## Run

```sh
cd apps/strait
scripts/check-specs.sh workflowwait
```

## Child runs at the run quota

Decision of the founder (2026-12-15). `StartKid` starts the child only when the project has room under its run
quota: the timer batch takes the admission locks of its projects first (`store.LockProjectsAdmission`), and
`store.Queries.StartWorkflowChild` asks `runs.Admission.AdmitChild` before it inserts. At the quota it arms the
`workflow_invoke` timer again (`workflowChildRetryAt`: 1 s doubling to 60 s, never past the invoke's timeout) and
changes nothing else; once the invoke's own timeout passed the step fails with `strait.quota_exceeded`.
`QuotaTurn` lets the project reach its quota and have room again.

| Configuration | Without the guard | Fails |
|---|---|---|
| `WorkflowWaitQuota.cfg` | one invoke, the quota comes and goes, timeout at 2 | passes |
| `WorkflowWaitBrokenPastQuota.cfg` (`QuotaAdmits`) | the child starts at the quota | `NeverPastQuota` |
| `WorkflowWaitBrokenQuotaAtOnce.cfg` (`QuotaWaits`) | the step fails at the quota before its timeout | `QuotaFailsAtTimeout` |
