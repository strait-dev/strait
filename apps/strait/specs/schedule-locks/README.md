# Schedule locks

The transactions that hold a schedule row together with the admission lock of its project, or that hold something
between the two, and the order each takes its locks in.

```sh
cd apps/strait
scripts/check-specs.sh schedule-locks
```

## Promise

No set of them can wait for each other in a circle. Every transaction takes what it needs in this order:

1. the admission lock of the project, several of them in key order (`store.LockProjectsAdmission`);
2. the settings row of the project;
3. the job, pipeline or workflow;
4. its schedules, by id.

A batch of the schedule leader reads which schedules are due without a lock, takes the admission locks of the projects
whose job schedules it found, and only then locks the rows, with the check that each is still due.

## Configurations

| File | Model | Result |
|---|---|---|
| `ScheduleLocks.cfg` | the code, all seven transactions at once | holds, 3,184 distinct states |
| `ScheduleLocksBroken.cfg` | mutated: the batch locks its rows first; the fire of an old leader that skips | must deadlock |
| `ScheduleLocksBrokenTrigger.cfg` | the same batch, a trigger held to a limit and an edit of the target, with one leader | must deadlock |
| `ScheduleLocksBrokenSettings.cfg` | the same batch, a trigger held to a limit and a change of the project's time zone | must deadlock |

## What each transaction stands for

| Transaction | Code |
|---|---|
| `batch`, `oldbatch` | `runFireTx`, `internal/scheduler/cron_batch.go`, with `takeSchedules` and `lockCronAdmission`, `internal/store/schedules.go`; two while the leader changes |
| `skipfire` | the run of a workflow schedule that skips, or whose project has a run quota: `workflowStarter.admit`, `internal/scheduler/cron_start.go`, then `triggerWorkflowTx` with `lockWorkflowForTrigger` and `holdScheduleFire` |
| `openfire` | the run of a pipeline schedule (`holdPipelineFire`), or of a workflow schedule that counts nothing |
| `trigger` | an API trigger of a job with a rate limit in a project with a run quota: `store.LockAdmission` |
| `edit` | `UpdateSchedule`, `DeleteSchedule` and the others of `internal/store/schedule_resources.go`, and an update or delete of the target, whose trigger locks its schedules |
| `settings` | a change of the time zone of a project (`recheck_project_schedules`) |

## Left out

A sync of an endpoint (`internal/rest/endpoint_sync_schedules.go`), which edits the schedules of several targets in one
transaction, the stored ones by id and then the new ones: it may lock a target while it holds a schedule of another
one, and no transaction above waits for a target while it holds a schedule.
Several projects in one batch ([cron-shards](../cron-shards/README.md)); rows of one table, which every writer locks by
id; the config lock of a project, which an edit takes shared before all of these and no fire takes; the rows of `runs`
([lockorder](../lockorder/README.md)), which come after.
