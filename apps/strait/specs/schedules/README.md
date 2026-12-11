# Schedule fire model

`Schedules.tla` models one schedule fired by one leader from its durable row in `schedules`, with
leadership lost mid-pass, process deaths and failed calls.

```sh
cd apps/strait
everystate -workers auto -config specs/schedules/Schedules.cfg specs/schedules/Schedules.tla
```

## Promises

Taken from [scheduling.mdx](../../../docs/concepts/scheduling.mdx) and the code:

1. Each scheduled time creates at most one run, across leader changes and restarts.
2. No scheduled time is lost: until the latest one is decided, the row still holds it, and after
   downtime one run is created for it (or an overlap policy decides against it).
3. `skip` and `skip_if_running` create no run while another run of the schedule is active;
   `cancel_running` replaces the active runs.

The row holds `next_fire_at` (when to look next) and `pending_since` (set when a fire is put off).
Their `COALESCE` is the watermark: every scheduled time at or after it is undecided.

Job schedules and workflow schedules take different paths. A job fire moves the row, claims the fire
key, checks and creates the run in one transaction. A workflow run is written by the engine in its
own transaction, so the row moves only after the fire is decided; until then a crash leaves the row
due, and a claim with a 2 minute lease plus one cron run per fire key keep the retry from creating a
second run.

## Configurations

| File | Model | Checks | Result |
|---|---|---|---|
| `Schedules.cfg` | the code, 1 crash and 1 failed call | every property in the module | holds, 225,824 distinct states |
| `SchedulesHandover.cfg` | the code, 1 leader session lost mid-pass | every property in the module | holds, 250,814 distinct states |
| `SchedulesCombined.cfg` | the code, all three at once | the invariants | holds, 10,061,155 distinct states |
| `SchedulesBroken.cfg` | mutated: no `AdvanceInFireTx` | `NeverLost` | must fail |
| `SchedulesBrokenWorkflowAdvance.cfg` | mutated: no `AdvanceAfterRun` | `NeverLost` | must fail |
| `SchedulesBrokenForgottenWatermark.cfg` | mutated: no `KeepWatermark` | `NeverLost` | must fail |
| `SchedulesBrokenNoClaimKey.cfg` | mutated: no `ClaimKey` | `AtMostOneRunPerFire` | must fail |
| `SchedulesBrokenNoUniqueFireKey.cfg` | mutated: no `UniqueFireKey` | `AtMostOneRunPerFire` | must fail |

Nothing is assumed about how long a fire takes: a fire may outlive its lease and its leader's term.

Each mutation removes one guard of the code:

- `AdvanceInFireTx`: `next_fire_at` commits ahead of the run. A leader dies between the two and the
  row no longer holds the time.
- `AdvanceAfterRun`: the same for a workflow, whose row is moved with the batch instead of after the
  engine wrote the run.
- `KeepWatermark`: a failed fire is put off by moving `next_fire_at` only. The next pass plans from
  the new value and the failed time is older than it.
- `ClaimKey`: the row alone does not know what an earlier version of Strait fired before the
  backfill, so a fire without its key repeats it.
- `UniqueFireKey`: a leader loses its session, stalls past its lease after seeing no run, and the
  next leader creates one; the first then creates another.

## Bounds

One schedule; 2 processes; 2 due times one minute apart, then none for a while; a lease of 2
minutes; up to 1 process death, 1 failed call and 1 lost leader session. Liveness is not checked in
`SchedulesCombined.cfg`: it does not fit in memory there.

## What each action stands for

| Action | Code |
|---|---|
| `Tick` | the database clock, which decides what is due |
| `Acquire`, `EndTerm`, `Drop` | `CronScheduler.Run` and `lead`, `internal/scheduler/cron_leader.go`: a session advisory lock held for one term; `Drop` is the server ending that session |
| `Crash`, `Restart` | the process dies; everything it knows about the schedule is in the row and the claim |
| `Take` | `TakeDueSchedules`, `internal/store/schedules.go`, and `planSchedule`, `internal/scheduler/cron_plan.go` |
| `Advance`, `JobClaim`, `JobCount`, `JobCommit` | one transaction: `MoveSchedules`, `ClaimCronFires` and `fireJobsInTx`, `internal/scheduler/cron_batch.go` |
| `Fault`, `Defer` | the fire transaction rolls back and `MoveSchedules` puts the schedule off with `pending_since`, a compare-and-set on `next_fire_at` |
| `WfClaim`, `WfRefused`, `WfExists`, `WfCount`, `WfKeep` | `startCronWorkflowRun`, `workflowOverlapRejection`, `workflowFire.keep` and `settleRefusedWorkflowFire`, `internal/scheduler/cron.go` |
| `WfTrigger` | `TriggerWorkflow`; `CreateWorkflowRunBootstrap`, `internal/store/workflow_runs.go`; `idx_workflow_runs_cron_fire_key` |
| `WfAdvance` | `MoveSchedules` after the fire is decided |
| `Finish` | an active run reaches a final state |

## Observed, not a broken documented promise

- Under `cancel_running`, a late fire of an older time that commits after the fire of a newer time
  cancels the newer time's run and keeps the older one. The documentation does not say which time
  wins.
- A failed cancel keeps the new run next to the old ones, on purpose.
- Not modelled, from reading the code: the `cancel_running` cancel selects the states `scheduled`,
  `queued`, `running`, `waiting` (`runCancelableStates`, `internal/store/run_moves.go`), so it
  leaves a paused run in place.

## Left out

Cron expressions, time zones and daylight saving (`cronLastDue` is taken to be right); the rule that
a time before the last definition change is not replayed; pause, disable or delete while a pass runs
(the arm triggers rewrite or delete the row, and the compare-and-set then leaves it alone); quotas,
rate limits and throttled enqueues (each is a decision that claims the time); execution windows; the
expiry and cleanup of kept claims (25 hours or more); manual triggers beside a fire; root steps of a
workflow run starting after the run is written; several schedules in one batch, which share a
transaction that is split into halves until the failing fire stands alone; `max_concurrent_runs` above one,
which takes the same lock and count as `skip_if_running`. The model treats a count made after the
lock as seeing every run committed under it, which is PostgreSQL at read committed.
