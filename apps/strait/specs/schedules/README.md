# Schedule fire claim model

`Schedules.tla` models the claim of one schedule's fire times by scheduler processes that all run
cron, with restarts and failed calls. Model last confirmed against the code at `b6a601b7f`.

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
lock, checks, run). A workflow fire is a claim with a 2 minute lease followed by separate
statements; the run is written in its own transaction, which counts the running runs under a lock
and is held to one cron run per fire key.

## Configurations

| File | Model | Checks | Result today |
|---|---|---|---|
| `Schedules.cfg` | the code, job and workflow schedules | every property in the module | holds, 2,969,153 distinct states |
| `SchedulesBroken.cfg` | mutated: `SplitClaim` | `LatestFireDecided` | must fail |
| `SchedulesBrokenRefusedHandled.cfg` | mutated: no `HandledOnlyWhenRun` | `LatestFireDecided` | must fail |
| `SchedulesBrokenNoUniqueFireKey.cfg` | mutated: no `UniqueFireKey` | `AtMostOneRunPerFire` | must fail |
| `SchedulesBrokenUnlockedWorkflowCount.cfg` | mutated: no `CountInRunTx` | `SkipHolds` | must fail |
| `SchedulesBrokenCountBeforeLock.cfg` | mutated: no `LockBeforeCount` | `SkipHolds` | must fail |

Nothing is assumed about how long a fire takes: a fire may outlive its lease.

Each mutation removes one guard of the code:

- `SplitClaim` moves `TryAcquireCronFire` out of the job fire transaction, so the claim commits by
  itself. A process claims the time, dies before the run is written, and every later load sees the
  key claimed.
- `HandledOnlyWhenRun`: a refused workflow claim on an old fire time is marked handled. One process
  claims the time, a call fails, and the next load reads its own live lease as proof of a run. No
  run is ever created.
- `UniqueFireKey`: a process claims a time, sees no run, and stalls past its lease. A second one
  takes the claim and creates the run; the first then creates another.
- `CountInRunTx`: two fires of different times both count no running run before either has written
  its own.
- `LockBeforeCount`: a fire counts no active run while another fire's run is not yet committed,
  then waits for that fire's lock and creates its own.

## Bounds

One schedule; 2 processes; 2 due times one minute apart, then none for a while; a lease of 2
minutes; up to 2 process deaths and 1 failed call. Safety was also run once and held for job
schedules with 3 processes and 3 due times (11.6 million states) and for workflow schedules with 3
due times (35.2 million states). Liveness was not checked at those sizes: it did not finish for
workflow schedules in 15 minutes.

## What each action stands for

Line numbers are at the commit above.

| Action | Code |
|---|---|
| `Tick`, `Timer` | the robfig entry runs `triggerJob`, `internal/scheduler/cron.go:229`, or `triggerWorkflow`, `cron.go:631`; `timerFire`, `internal/scheduler/cron_fire.go:137` |
| `Reload` | `LoadJobs`, `internal/scheduler/cron.go:149`, at start and from `runCronReloader`, `internal/scheduler/scheduler.go:302`; `missedFire`, `cron_fire.go:151` |
| `Crash`, `Restart` | the process dies; `handled` is in memory only, `markHandled`, `internal/scheduler/cron_fire.go:194` |
| `Fault` | a call returns an error: `handleCronJobFireError`, `internal/scheduler/cron.go:428`; the early returns in `startCronWorkflowRun`, `cron.go:674` |
| `JobClaim` | `TryAcquireCronFire`, `internal/store/cron_fire.go:37`, called at `internal/scheduler/cron.go:364` |
| `JobLock` | `pg_advisory_xact_lock` of the project, `internal/scheduler/cron.go:374` |
| `JobCount` | the `skip` case, `internal/scheduler/cron.go:381`; `CountActiveRunsForJob`, `internal/store/runs.go:3419` |
| `JobCommit` | `EnqueueInTx`, `internal/scheduler/cron.go:404`; the cancel, `cron.go:415`; `WithTx`, `internal/store/store.go:582` |
| `WfClaim` | `internal/scheduler/cron.go:686` to `695` |
| `WfRefused` | `settleRefusedWorkflowFire`, `internal/scheduler/cron.go:784` |
| `WfExists` | `CronWorkflowRunExists`, `internal/store/cron_fire.go:96`, called at `internal/scheduler/cron.go:709` |
| `WfCount` | `CountRunningWorkflowRuns`, `internal/store/workflow_versions.go:189`, called at `internal/scheduler/cron.go:730` |
| `WfTrigger` | `TriggerWorkflow`, `internal/scheduler/cron.go:745`; `CreateWorkflowRunBootstrap`, `internal/store/workflow_runs.go:511`; `takeWorkflowRunPlace`, `workflow_runs.go:559`; `idx_workflow_runs_cron_fire_key`, `migrations/000005_pipelines.up.sql:379` |
| `WfKeep` | `decided`, `internal/scheduler/cron.go:698`; `KeepCronFire`, `internal/store/cron_fire.go:72` |
| `Finish` | an active run reaches a final state |

## Observed, not a broken documented promise

- Under `cancel_running`, a late fire of an older time that commits after the fire of a newer time
  cancels the newer time's run and keeps the older one. The model reaches this state; the
  documentation does not say which time wins.
- A failed cancel keeps the new run next to the old ones, on purpose
  (`internal/scheduler/cron.go:417`).
- Not modelled, from reading the code: the `cancel_running` cancel selects stored statuses
  `scheduled`, `queued`, `running`, `waiting` (`bulkCancelTerminalQuery`,
  `internal/store/runs.go:2881`). A run resumed from a workflow pause still stores `paused` (see
  finding 1 of the [run model](../runs/README.md)), so it would not be canceled.

## Left out

Cron expressions, time zones and daylight saving (`cronLastDue` is taken to be right); the rule
that a time before the last definition change is not replayed; pause, disable or delete between a
load and a fire; quotas, rate limits and throttled enqueues (each is a decision that claims the
time); execution windows; the expiry and cleanup of kept claims (25 hours or more); manual
triggers beside a fire; root steps of a workflow run starting after the run is written; two
schedules of one project sharing the advisory lock; `max_concurrent_runs` above one, which takes
the same lock and count as `skip_if_running`. The model treats a count made after the lock as
seeing every run committed under it, which is PostgreSQL at read committed.
