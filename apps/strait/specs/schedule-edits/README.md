# Schedule edits model

`ScheduleEdits.tla` models one schedule that is changed, paused, resumed, deleted and made again, or whose target is
turned off and on, while leaders fire it. [schedules](../schedules/README.md) models the fire itself and takes the
schedule as fixed; this model takes a shorter fire and adds the operations with an answer.

```sh
cd apps/strait
scripts/check-specs.sh schedule-edits
```

## Promises

1. `AtMostOneRun`: a time of the schedule gets at most one run, also when the default schedule is deleted and made
   again with the same id.
2. `NoFireAfterAnswer`: once a delete, a pause, a change or a disable was answered, no run is created that it rules
   out. A run that committed before the answer stays.
3. `NoReplay`: a time before the last answered operation is not fired after it. A resumed schedule, a changed
   expression and a target that is back on start from that moment.
4. `NeverLost`: the latest due time since then has a run, was refused with a reason, or is still held by the row.
5. `NeverLate`: the row asks to be looked at no later than the next time of its expression.
6. `Settles`: once nothing changes any more, the latest due time is decided. It allows any delay: a lease that a
   dead leader left runs out first.

## How the code keeps them

The fire of a job moves the row, claims the fire key and writes the run in one transaction that holds the row. A
pipeline or workflow run is created in a transaction of its own after that one ended, so this transaction locks the target
and then the row `FOR SHARE`, and goes on only while `next_fire_at` is the value the leader read. Every operation
writes `next_fire_at` or deletes the row, so it is answered either before the run commits, and the run is there for
it to see, or before the lock, and the fire stops.

## Configurations

| File | Model | Checks | Result |
|---|---|---|---|
| `ScheduleEdits.cfg` | the code, 2 operations, 1 crash and 1 failed call | every invariant | holds, 413,793 distinct states |
| `ScheduleEditsHandover.cfg` | the code, 2 operations and 1 leader session lost mid-pass | every invariant | holds, 918,529 distinct states |
| `ScheduleEditsThree.cfg` | the code, 3 operations and 1 lost session | every invariant | holds, 3,220,641 distinct states |
| `ScheduleEditsSettles.cfg` | the code, 1 operation, 1 crash and 1 lost session | `Settles` | holds, 1,128,513 distinct states |
| `ScheduleEditsBroken.cfg` | mutated: no `FenceRun` | `NoFireAfterAnswer` | must fail |
| `ScheduleEditsBrokenBlindMove.cfg` | mutated: no `MoveIsCAS` | `NeverLost` | must fail |
| `ScheduleEditsBrokenNoClaimKey.cfg` | mutated: no `ClaimKey` | `AtMostOneRun` | must fail |
| `ScheduleEditsBrokenSilentChange.cfg` | mutated: no `ChangeArms` | `NeverLate` | must fail |
| `ScheduleEditsBrokenResumeReplays.cfg` | mutated: no `ResumeArms` | `NoReplay` | must fail |
| `ScheduleEditsBrokenTargetReplays.cfg` | mutated: no `TargetArms` | `NoReplay` | must fail |

## Bounds

One schedule of one target, with two definitions, due at minutes 1 and 2 or at 2 and 3; 2 processes; a clock of 3
minutes; up to 3 operations, 1 process death, 1 failed call and 1 lost leader session. `Kinds` is `inline` for a job
and `split` for a pipeline or workflow.

## What each action stands for

| Action | Code |
|---|---|
| `Tick` | the database clock |
| `Expire` | the lease of a split fire runs out (`cronStartLease`, `internal/scheduler/cron_start.go`) |
| `Acquire`, `Drop`, `EndTerm` | `CronScheduler.Run`, `internal/scheduler/cron_leader.go`; `Drop` is the server ending the session while the process goes on |
| `Crash`, `Restart` | the process dies, its transaction rolls back |
| `Fault` | a call of the fire fails and its transaction rolls back |
| `Change`, `Pause`, `Resume`, `Delete` | `UpdateSchedule`, `PauseSchedule`, `ResumeSchedule`, `DeleteSchedule`, `internal/store/schedule_resources.go`; a new cron on a job or pipeline through `put_default_schedule` |
| `Remake` | the cron of a job or pipeline is set again after it was removed: the default schedule has the id of its target |
| `Target` | a job, pipeline or workflow is turned off or on (`arm_job_schedule`, `arm_pipeline_schedule`, `arm_workflow_schedule`) |
| `Take` | `TakeDueSchedules`, `internal/store/schedules.go`, with `planBatch` and `scheduleTargetState`, `internal/scheduler/cron_batch.go` |
| `Commit` | the fire transaction of a job: `MoveSchedules`, `ClaimCronFires`, the run |
| `Claim`, `Asked` | `TryAcquireCronFire`, `GetCronFireRunID` and `CronFireKept` in `startScheduledRun` |
| `Trigger` | `CreatePipelineRunBootstrap` or `TriggerWorkflow` with `holdScheduleFire`, `internal/store/cron_fire.go` |
| `Keep` | `KeepCronFire` |
| `Advance`, `Defer` | `MoveSchedules` after the fire, which leaves a row alone whose `next_fire_at` changed |

`arm` beside `at` stands for `next_fire_at` as the database holds it: every operation writes the microsecond it ran at,
so two values that are the same minute in the model still differ.

## Left out

Overlap policies, limits and the payload schema (each decides a time, as `refused` does here); the moves of a schedule
with its target to another environment; the limit on the schedules of a target, which a create checks under the lock of
the target; several schedules in one batch; the locks a fire and an edit take besides the row, which
[schedule-locks](../schedule-locks/README.md) models.
