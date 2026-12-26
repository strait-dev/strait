# The queue ticker under one leader

The ready-event log shows events to a claim in ticks. One engine, the holder of the
`queue_ticker` advisory lock, runs the background of the log: ticks, the redelivery of returned
events, and the rotation of the event tables. When it dies nobody does until another engine has
the lock: about a second after a kill, and up to 21 s when the network of its lock session goes
silent (`specs/leader-failover` has the bounds).

That gap must not hide a committed event from a claim. A claim therefore never relies on the
leader: before it answers that there is nothing, it forces a tick of its own, in a transaction
that commits before it receives. The background tick is only for events that no claim comes for.

Rotation is safe without the lock as well. A holder that is paused, or whose session the server
ends early, can still rotate while the next one does. `maint_rotate_tables_step1` locks the row
of the queue and reads again whether a rotation is due, so a period gets one rotation whoever
leads.

| Configuration | What it checks | Result |
|---|---|---|
| `TickerLeader.cfg` | three engines, a silent session and a kill: one ticker, one rotation at a time, a claim sees what committed before it, every event is ticked and every period rotated in the end | passes, 80,477 states |
| `TickerLeaderTwoLeaders.cfg` | the holder notices too late, two lead: a claim still sees everything, and a period has one rotation | passes, 112,853 states |
| `TickerLeaderBroken.cfg` | claims leave the ticks to the leader | a claim between two leaders misses a committed event |
| `TickerLeaderBrokenLateStop.cfg` | the holder notices after the server frees the lock | two engines rotate at once |
| `TickerLeaderBrokenNoRowLock.cfg` | the same, and a rotation does not look again whether it is due | two rotations in one period |
| `TickerLeaderBrokenLiveNoLease.cfg` | the server never ends the silent session | an event without a claim is never ticked |

The tests show the same on real processes: `TestQueueTickerRunsOnOneEngine` (one ticker, the next
one, and a claim with none), `TestQueueTickerNeedsAnEngine`, and `TestTickerLeaderKill` (kills
under load, with a gap of 8 s).

## What each action stands for

| Action | Code |
|---|---|
| `Acquire`, `Rejoin` | `scheduler.RunAsLeader` asks for `QueueTickerLockID` every second (`startQueueTicker`) |
| `Cut`, `Pass` | the network of the lock session goes silent, and time passes |
| `Detect` | `watchLockSession` returns `ErrLockSessionLost`; the context of `RunTicker` ends, and the statement it runs with it |
| `ServerReleases` | `idle_session_timeout` ends the session, which frees the lock |
| `Kill`, `Start` | an engine process is killed, and comes back |
| `Commit` | an enqueue commits with its ready event |
| `BackgroundTick` | `RunTicker` calls the ticker of every queue |
| `ClaimBegins`, `ClaimReceives` | `DequeueN` asks for a batch, and `receiveWithLag` answers |
| `ClaimForces` | `maybeForceTick` |
| `PeriodPasses` | `QUEUE_PGQUE_ROTATION_PERIOD` is over |
| `RotationBegins`, `RotationCommits` | `Maintain` lists the queues that are due and calls `rotateTablesStep1` for each |

## Assumptions

- The claim of the model is one that would answer that there is nothing. A claim that still has
  unread ticks or runs in hand forces no tick, and the events behind those wait for the next claim.
- A claim that shares the tick of another one began before that tick did, which is the same as
  forcing it. One that comes inside `ForcedTickGap` waits the gap out and then forces
  (`waitForcedTickGap`), so the gap delays it and hides nothing.
- A forced tick that fails is a database error: the claim then sees what was ticked before, and
  the next poll asks again.
- Returned events are outside the model. They are redelivered by the next leader, so a gap makes
  a retry of the same event late, never a new one.
