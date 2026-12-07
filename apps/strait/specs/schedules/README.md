# Schedule fire claim model

`Schedules.tla` models the claim of one schedule's fire times by scheduler processes that all run
cron, with restarts and failed calls. Model last confirmed against the code at `d6ab717bb`
(`d87f58de7` changes none of the files named below).

```sh
cd apps/strait
everystate -workers auto -config specs/schedules/Schedules.cfg specs/schedules/Schedules.tla
```

## Promises

Taken from [scheduling.mdx](../../../docs/concepts/scheduling.mdx) and the code:

1. Each scheduled time creates at most one run, across several scheduler processes and restarts.
2. After downtime, one run is created for the latest missed time (or an overlap policy decides
   against it).
3. `skip` and `skip_if_running` create no run while another run of the schedule is active;
   `cancel_running` replaces the active runs.

Job schedules and workflow schedules take different paths. A job fire is one transaction (claim,
checks, run). A workflow fire is a claim with a 2 minute lease followed by separate statements.

## Configurations

| File | Model | Checks | Result today |
|---|---|---|---|
| `Schedules.cfg` | the code, job schedules | `TypeOK`, `AtMostOneRunPerFire`, `JobRunHasClaim`, `CancelRunningHolds`, `LatestFireDecided` | holds, 95,839 distinct states |
| `SchedulesWorkflow.cfg` | the code, workflow schedules, no fire outlives its lease | `TypeOK`, `AtMostOneRunPerFire` | holds, 787,386 states |
| `SchedulesBroken.cfg` | mutated | `LatestFireDecided` | must fail |
| `SchedulesFinding*.cfg` | the code | one broken promise each | fail: these are the findings below |
| `SchedulesFixed.cfg` | the code plus the suggested fixes | every property in the module | holds, 1,429,683 states |

`SchedulesFixed.cfg` is not a description of the code. It exists to show that the suggested fixes
close every counterexample without opening another one at these bounds.

The Broken mutation moves `TryAcquireCronFire` out of the fire transaction, so the claim commits by
itself. Counterexample: a process claims the time, dies before the run is written, and every later
load sees the key claimed and marks the time handled.

## Bounds

One schedule; 2 processes; 2 due times one minute apart, then none for a while; a lease of 2
minutes; up to 2 process deaths and 1 failed call. Also run once and holding: job schedules with 3
processes and 3 due times (13.7 million states), and workflow schedules with 3 due times
(10.2 million states).

## What each action stands for

Line numbers are at the commit above.

| Action | Code |
|---|---|
| `Tick`, `Timer` | the robfig entry runs `triggerJob`, `internal/scheduler/cron.go:229`, or `triggerWorkflow`, `cron.go:630`; `timerFire`, `internal/scheduler/cron_fire.go:137` |
| `Reload` | `LoadJobs`, `internal/scheduler/cron.go:149`, at start and from `runCronReloader`, `internal/scheduler/scheduler.go:302`; `missedFire`, `cron_fire.go:151` |
| `Crash`, `Restart` | the process dies; `handled` is in memory only, `internal/scheduler/cron_fire.go:188` |
| `Fault` | a call returns an error: `handleCronJobFireError`, `internal/scheduler/cron.go:421`; the early returns in `startCronWorkflowRun`, `cron.go:673` |
| `JobClaim` | `TryAcquireCronFire`, `internal/store/cron_fire.go:37`, called at `internal/scheduler/cron.go:364` |
| `JobCount` | the `skip` case, `internal/scheduler/cron.go:374`; `CountActiveRunsForJob`, `internal/store/runs.go:3419` |
| `JobLock` | `checkCronAdmission`, `internal/scheduler/cron.go:513` (the lock at 519) |
| `JobCommit` | `EnqueueInTx`, `internal/scheduler/cron.go:397`; the cancel, `cron.go:406`; `WithTx`, `internal/store/store.go:582` |
| `WfClaim` | `internal/scheduler/cron.go:686` to `698` |
| `WfExists` | `CronWorkflowRunExists`, `internal/store/cron_fire.go:94`, called at `internal/scheduler/cron.go:713` |
| `WfCount` | `CountRunningWorkflowRuns`, `internal/store/workflow_versions.go:189`, called at `internal/scheduler/cron.go:734` |
| `WfTrigger` | `TriggerWorkflow`, `internal/scheduler/cron.go:749`; `CreateWorkflowRunBootstrap`, `internal/store/workflow_runs.go:498` |
| `WfKeep` | `decided`, `internal/scheduler/cron.go:702`; `KeepCronFire`, `internal/store/cron_fire.go:72` |
| `Finish` | an active run reaches a final state |

## Findings

None of these was reproduced against PostgreSQL; each follows from the code lines cited.

### 1. A workflow catch-up that fails once is lost

`SchedulesFindingLostWorkflowFire.cfg`. A schedule's latest due time is more than 2 minutes old.
A process claims it with the 2 minute lease, and then `TriggerWorkflow` (or the count, or the
lookup) returns an error, or the process restarts. The next load, about a minute later or at
start, finds the claim refused. Because `now.Sub(fire.scheduledAt) > cronWorkflowFireLease`
(`internal/scheduler/cron.go:694`) it calls `markHandled`, reading its own live lease as "a kept
claim, so the run exists". No run exists, and this process never replays the time. A second
process that looked during the lease does the same.

The time stays lost unless some process that has not marked it loads after the lease has run out.
One process and one failed call are enough; so is one restart.

Suggested fix: in the refused branch, mark the time handled only when `CronWorkflowRunExists`
says the run is there. A time decided without a run (an overlap skip) is then asked about again on
each load, which costs one refused claim per minute and creates nothing.

### 2. A workflow fire slower than its lease can create two runs

`SchedulesFindingSlowWorkflowFire.cfg`. Process A claims a time, sees no run, and stalls for more
than 2 minutes before `TriggerWorkflow` commits (a slow database, a pool with no free connection;
the fire has no deadline). Process B takes the expired claim, sees no run, and creates one. A then
creates a second. `KeepCronFire` does not check who holds the claim.

Suggested fix: a unique index on `workflow_runs` for the fire key of cron runs, for example on
`(workflow_id, (tags->>'cron_fire_key'))` where `triggered_by = 'cron'`. Creating the workflow run
in the claiming transaction, as jobs do, would also close finding 1.

### 3. `skip_if_running` and `max_concurrent_runs` can be passed by two fires

`SchedulesFindingWorkflowSkipOverlap.cfg`. The fire of one due time counts no running run and has
not yet created its own when the fire of the next due time counts. Both create a run.
`startCronWorkflowRun` (`internal/scheduler/cron.go:733`) and `enforceWorkflowConcurrency`
(`internal/workflow/engine.go:275`) both read the count with nothing held. The window is the time
from the count to the commit of the run, and two fires of different times overlap only when one is
late (a catch-up, or a stalled process). The second function is shared with manual triggers.

Suggested fix: take an advisory lock on the workflow and count inside the transaction of
`CreateWorkflowRunBootstrap`.

### 4. The job `skip` policy counts before it locks

`SchedulesFindingJobSkipOverlap.cfg`. Process A's fire (a late one) has claimed an earlier time,
counted no active run and not committed. Process B's fire of the next time counts, also sees none,
then waits for A's advisory lock, takes it after A commits, and creates its run without counting
again. Two active runs under `skip`. The window is the length of one fire transaction.

Suggested fix: take `pg_advisory_xact_lock` before the overlap switch
(`internal/scheduler/cron.go:372`), so the count is made under it.

## Observed, not a broken documented promise

- Under `cancel_running`, a late fire of an older time that commits after the fire of a newer time
  cancels the newer time's run and keeps the older one. The model reaches this state; the
  documentation does not say which time wins.
- A failed cancel keeps the new run next to the old ones, on purpose
  (`internal/scheduler/cron.go:407`).
- Not modelled, from reading the code: the `cancel_running` cancel selects stored statuses
  `scheduled`, `queued`, `running`, `waiting` (`bulkCancelTerminalQuery`,
  `internal/store/runs.go:2923`). A run resumed from a workflow pause still stores `paused` (see
  finding 1 of the [run model](../runs/README.md)), so it would not be canceled.

## Left out

Cron expressions, time zones and daylight saving (`cronLastDue` is taken to be right); the rule
that a time before the last definition change is not replayed; pause, disable or delete between a
load and a fire; quotas, rate limits and throttled enqueues (each is a decision that claims the
time); execution windows; the expiry and cleanup of kept claims (25 hours or more); manual
triggers beside a fire; root steps of a workflow run starting after the run is written; two
schedules of one project sharing the advisory lock. The model treats `CountActiveRunsForJob` as
seeing committed rows only, which is PostgreSQL at read committed.
