# Release of a scheduled run when it is due

## Promise

A scheduled run is queued once, not before its time, and a run that is due leaves `scheduled` even
when the notification that should wake the leader is lost. A run canceled in between stays
canceled. The run has its whole start window from the moment it is queued, however late that is.

## What each action stands for

| Action | Code |
|---|---|
| `Reschedule` | `store.Queries.RescheduleRun`; the trigger `notify_queue_wake_update_stmt` tells the leader of a run that is due before its next look |
| `Look` | `scheduler.DelayedPoller` reading `store.Queries.NextRunDelay`: release what is due, or sleep until the next due time, an interval at most |
| `Due`, `Wake` | `store.TimerSession.Wait`: the sleep is over, or a notification ends it |
| `Release` | `queue.PgQueQueue.ActivateDueRuns`: `store.ActivateScheduledRuns` and the ready events, in one transaction |
| `Cancel`, `Start` | a cancel by a user and a claim, which takes no run past its window |
| `Expire` | `scheduler.Reaper` ending the runs of `store.Queries.ListExpiredRuns` |

Both leaders of the model act at any time, so no property rests on the leader lock
(`store.LeadDueRuns`): a leader whose session ended may still be in the middle of a release.

The model extends `RunFSM` (the symlink to `specs/common/RunFSM.tla`) and checks `RunMovesLegal`:
the run only takes edges of the run state machine.

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/activation
everystate Activation.tla                                     # exit 0
everystate -config ActivationBroken.cfg Activation.tla        # exit 12
```

| Configuration | What it checks | Expected |
|---|---|---|
| `Activation.cfg` | a run moved to a sooner time | passes |
| `ActivationLater.cfg` | a run moved to a later time, with a release of the old time under way | passes |
| `ActivationLostWake.cfg` | a run due after the model ends is moved to a near time and the wake is lost; the interval finds it | passes |
| `ActivationBroken.cfg` | the release does not check the state on the row it locked: a canceled run is queued | violation |
| `ActivationBrokenDueWindow.cfg` | the window counts from the due time and covers scheduled runs: a late run expires before it had its window | violation |
| `ActivationBrokenNoPoll.cfg` | the leader trusts the notification and does not look once an interval: a due run stays scheduled | violation |

## Bounds and limits

One run, one reschedule, two leaders and five ticks. Batches are not modeled: each run of a batch
is moved under its own row lock. Retries and snoozes are released by the same loop and have no
start window, because they have started. A sleep of the leader is one tick, and how late a
release may be is measured by LOAD-010, not here.
