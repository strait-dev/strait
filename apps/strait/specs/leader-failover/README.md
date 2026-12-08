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
runs, because 10 s < 15 s. `LeaderFailover.cfg` checks both, with the holder's stop time at its
upper bound and the server's release at its lower bound. `LeaderFailoverBroken.cfg` lets the holder
notice later than the server frees the lock and two loops lead.

The outbox relay holds its leader lock in a session of its own (`store.OutboxListener`), not in a
`RunWithAdvisoryLock` section, and follows the same numbers: it pings every `PingInterval`, stops
leading when a ping fails or takes `PingTimeout`, and its session has the same lease.
`TestTRIG034_OutboxRelayOnASilentSessionStopsAndIsReplaced` shows it, and
`TestTRIG034_EveryLeaderOnASilentSessionIsReplaced` runs every lock a scheduler loop takes (21 of
them, listed in `leaderLocks`) against a session that goes silent. A loop that takes a new lock
must be added to that table: `TestTRIG034_EveryLeaderLockIsInTheLivenessTable` fails otherwise,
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
| The claim by a surviving process | the delayed poller's `POLLER_INTERVAL` (1 s) |

The sum is under 30 s, against the bar of 45 s: the three kills of the test came back after 21.1,
26.0 and 27.0 s. Only the scan interval is new, and it changes how often an existing step runs,
not the protocol: the model of the lock and of the run (`specs/runs`) are unchanged. When the
network goes silent as well, the lock waits for the 21 s above, and the two add up.

## What each action stands for

| Action | Code |
|---|---|
| `Acquire` | `RunWithAdvisoryLock` takes the lock and sets the lease (`takeSessionLock`) |
| `Cut` | the network of the lock session goes silent |
| `Tick` | a minute passes without a ping reaching the server |
| `Detect` | `watchLockSession` returns `ErrLockSessionLost`; the loop's context is canceled and the session closed |
| `ServerReleases` | `idle_session_timeout` ends the session, which frees the lock |

## Assumptions

- Pings and the idle timer use the same clock units; the model counts minutes for both.
- One lock, one session. A loop that nests a second leader lock is outside the model.
- It covers a session that stops answering. A session that ends with a close is freed at once.
