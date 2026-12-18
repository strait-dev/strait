# Leader failover on a silent session

A singleton loop (the schedule leader, the reaper) leads while one database session holds its
advisory lock, and the session is idle while the loop works on other connections. When the
network of that session dies without a close, the server keeps the lock and no standby can lead.

Two bounds (`store.LockSessionLiveness`, used by `RunWithAdvisoryLock`) close that:

- The holder pings its session every 5 s. A ping that fails or takes 5 s cancels the loop's context
  and returns `ErrLockSessionLost`: the holder stops within 10 s.
- The session gets `idle_session_timeout` = 20 s. Each ping renews it, so the server ends a
  session whose pings stop arriving between 15 s and 20 s after the network dies, which frees the
  lock. A standby then leads on its next retry (1 s for the schedule leader).

A standby therefore leads within about 21 s of the network dying, and never while the old holder
runs, because 10 s < 15 s. The model takes the holder's stop time at its upper bound and the
server's release at its lower bound.

## Two leaders, and the fence

The 10 s hold only for a process that runs. One that is paused, or whose session the server ends
early, can still work while a standby already leads. Its loop writes over other connections, which
do not know about the lock, so the lock alone cannot stop it. The fence is the fire key: a schedule
fire claims `schedule:<job>:<time>` in the transaction that writes its run, and a second claim writes
no run. The model has two fire times and lets a leader commit a fire it read before it lost the lock.

## Three engines and a rolling replace

Three engine processes ask for each lock. `Stop` ends a process (a kill, or a deploy) and `Start`
brings it back; with `Rolling` a process stops only while the others are up. One can then be down
while another has lost its session, and the third still leads. With two engines nobody could.

| Configuration | What it checks | Result |
|---|---|---|
| `LeaderFailover.cfg` | one leader, one run for each time, a standby always exists, the loop leads again, no time is lost | passes, 6,178 states |
| `LeaderFailoverTwoLeaders.cfg` | the leader notices too late, two lead, and each time still has one run | passes, 7,972 states |
| `LeaderFailoverLostRun.cfg` | a run lost at any step is found within one scan interval of a leader that works | passes, 13,578 states |
| `LeaderFailoverBrokenCallsInPass.cfg` | the pass that looks for lost runs also calls endpoints of customers | a lost run waits for the endpoints |
| `LeaderFailoverBroken.cfg` | the leader notices after the server frees the lock | two leaders |
| `LeaderFailoverBrokenNoFireKey.cfg` | the same, and a fire claims no key | two runs for one time |
| `LeaderFailoverBrokenNoLease.cfg` | the server never ends the silent session | nobody leads again |
| `LeaderFailoverBrokenTwoEngines.cfg` | two engines, a deploy and a silent session at once | no process can lead |
| `LeaderFailoverBrokenAtOnce.cfg` | the deploy stops every engine at once | no process can lead |

The crash tests show the same on real processes: `TestDUR056_HolderOfEachSingletonKilled` (a kill),
`TestDUR053_RollingReplaceOfEveryEngine` (a deploy), and `TestTRIG035_TwoScheduleLeadersMakeOneRun`
(two leaders across a fire time).

## Where the lock is held

The outbox relay holds its leader lock in a session of its own (`store.OutboxListener`), not in a
`RunWithAdvisoryLock` section, and follows the same numbers: it pings every `PingInterval`, stops
leading when a ping fails or takes `PingTimeout`, and its session has the same lease.
`TestTRIG034_OutboxRelayOnASilentSessionStopsAndIsReplaced` shows it, and
`TestTRIG034_EveryLeaderOnASilentSessionIsReplaced` runs the lock of every singleton
(`scheduler.Singletons`) against a session that goes silent. A loop that takes a new lock
must be added to that registry: `TestTRIG034_EveryLeaderLockIsInTheLivenessTable` fails otherwise,
and `TestTRIG034_SessionAdvisoryLocksAreTakenOnlyWhereTheSessionIsKeptAlive` fails for a session
lock taken anywhere but `RunWithAdvisoryLock` and the relay listener.

The condition behind the numbers is `Lease > 2 * PingInterval + PingTimeout`; the integration test
`TestDefaultLockSessionLivenessNoticesBeforeTheServerDoes` fails when a setting breaks it.

## How this adds up after a kill

A process that is killed closes its sockets, so the server frees its leader locks at once and a
standby leads on its next retry. What a kill leaves behind is the runs it held, and those move
when their lease is over (DUR-006, `TestP0BarFailover`):

| Step | Bound with the shipped settings |
|---|---|
| The last heartbeat before the kill | up to `HEARTBEAT_INTERVAL` (5 s) before it |
| The lease runs out | `STALE_THRESHOLD` (20 s) after that heartbeat |
| The reaper's leader looks for stale runs | within a quarter of the threshold (5 s), `reaperScanTicks` |
| The retry delay of the requeued run | 1 s by default, with jitter |
| The claim by a surviving process | the delayed poller releases the retry when it is due; when the kill also took its leader, within about two intervals (`POLLER_INTERVAL`, 1 s) |

The third step holds because the pass that looks for stale runs waits for no endpoint of a customer:
the rotation of API keys, which does, is the singleton `api_key_rotation` with a lock of its own.
`TestReaperRecovery_DUR375_HangingRotationWebhooksDoNotDelayLostRuns` shows it.

The sum is under 30 s, against the bar of 45 s: the three kills of the test came back after 21.1,
26.0 and 27.0 s. Only the scan interval is new, and it changes how often an existing step runs,
not the protocol: the model of the lock and of the run (`specs/runs`) are unchanged. When the
network goes silent as well, the lock waits for the 21 s above, and the two add up.

## What each action stands for

| Action | Code |
|---|---|
| `Acquire` | `RunWithAdvisoryLock` takes the lock and sets the lease (`takeSessionLock`) |
| `Cut` | the network of the lock session goes silent |
| `Tick` | time passes without a ping reaching the server |
| `Detect` | `watchLockSession` returns `ErrLockSessionLost`; the loop's context is canceled and the session closed |
| `ServerReleases` | `idle_session_timeout` ends the session, which frees the lock |
| `Rejoin` | the loop asks for the lock again on a new session (`RunWithAdvisoryLock`) |
| `Stop`, `Start` | an engine process is killed or replaced, and comes back |
| `Read` | `TakeDueSchedules` returns the schedules that are due |
| `Commit` | the fire transaction (`runFireTx`) claims the fire key, writes the run and moves the schedule |
| `RollBack` | the canceled context ends the fire transaction |
| `LoseRun` | an engine or a worker dies and the lease of its run ends |
| `Wait`, `Look` | the scan ticks of the `reaper` job (`reaperScanTicks`), and `reapStale` |
| `Call` | a step of the same pass that waits for endpoints of customers. Only the broken configuration has one |

## Assumptions

- Pings and the idle timer use the same clock units; the model counts ticks for both.
- One lock, one session. A loop that nests a second leader lock is outside the model.
- `Read` and `Commit` are two steps, which is weaker than the code: `TakeDueSchedules` also locks the
  schedule rows, so two leaders seldom get as far as the key.
- One session loses its network, and each process stops once.
- It covers a session that stops answering. A session that ends with a close is freed at once.
