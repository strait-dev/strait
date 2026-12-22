# Admission lock

A project's run quota has a last free place that a schedule fire and an API trigger can both see.
Each counts the project's runs and inserts one only if the count is under the quota, so they
must count one after the other. The API took the settings row and the fire took an advisory lock,
which exclude only their own kind, and both inserted.

Both now take the project's advisory lock (`store.ProjectAdmissionLockKey`) first: the API before
its settings and job rows (`store.LockAdmission`), the fire alone (`lockCronAdmission`). One lock
order for both, so neither waits for a lock the other holds while it waits for one of its own.
`Admission.cfg` checks the quota holds with two fires and two triggers; `AdmissionBroken.cfg`
leaves the API with its row alone and exceeds it.

## What each action stands for

| Action | Code |
|---|---|
| `FireLock` | `lockCronAdmission` (`internal/store/schedules.go`) takes `pg_advisory_xact_lock` for the project |
| `TriggerLockA` | `store.LockAdmission` takes the same advisory lock |
| `TriggerLockR` | `store.LockAdmission` locks the settings row (and the job row) |
| `Count` | `runs.Admission` counts the project's runs on the transaction. The count stops at the quota (`store.Queries.CountProjectAdmissionRunsUpTo`), and `seen < Quota` holds for the stopped count exactly when it holds for the full one |
| `Insert` | the run is inserted when the count was under the quota |
| `Commit` | the transaction ends and releases both locks |
| `WorkflowInsert` | the workflow trigger (`store.Queries.TriggerWorkflow`): its run goes in with no lock and no count, unless WorkflowAdmits |
| `ChildDecide` | the start of the child of an invoke (`store.Queries.StartWorkflowChild` with `runs.Admission.AdmitChild`): under the lock the timer batch took first (`workflows.fireWaitTimers`, `store.LockProjectsAdmission`), the child starts only under the quota, and counts on the runs meter (`queue.UsageChildMeter`); with no room in the period it is rolled back and its step fails at once |
| `ChildInsert` | the code before: `StartWorkflowChild` inserted the child with no lock and no count |
| `ChildCommit`, `ChildRetry` | the batch commits; at the quota it armed the `workflow_invoke` timer again (`workflowChildRetryAt`, 1 s doubling to 60 s) |
| `ChildTimeout` | the invoke's own timeout (`opened_at` plus `timeout_ms`) passes; the start then fails the step with `strait.quota_exceeded` |
| `End` | a counted run of the project ends and frees a place |

## Workflow runs

`CountProjectQueuedRuns` counts the runs of every kind, workflow runs among them, but the workflow
trigger takes no admission lock and counts nothing, and the executor hands a claimed workflow run to
the workflow engine before `admitRun`. So a workflow trigger can fill the last place in the same
moment as a fire or an API trigger. `AdmissionBrokenWorkflow.cfg` was the code and breaks
`NeverOverQuota`; `AdmissionWorkflow.cfg` takes the lock and counts (`WorkflowAdmits`), as the code now does, and holds.
Whether run quotas are meant to bind workflow runs is a question for the plan; the model says only
that today they are counted and not kept.

| Configuration | Model | Result |
|---|---|---|
| `Admission.cfg` | two fires, two API triggers | holds |
| `AdmissionBroken.cfg` | the API takes its row alone | breaks `NeverOverQuota` |
| `AdmissionWorkflow.cfg` | and a workflow trigger that admits | holds |
| `AdmissionBrokenWorkflow.cfg` | and a workflow trigger with no lock and no count, as the code was | breaks `NeverOverQuota` |
| `AdmissionChildren.cfg` | a fire, a trigger, a workflow trigger, two child starts that admit, one run that ends | holds |
| `AdmissionBrokenChildren.cfg` | a child start with no lock and no count, as the code was | breaks `NeverOverQuota` |
| `AdmissionPeriod.cfg` | a fire, a trigger and two child starts of a project whose daily or monthly run limit has room for two | holds, with `EachRunCounts` and `NeverPastPeriod` |
| `AdmissionBrokenChildUncounted.cfg` | a child start that counts nothing on the runs meter (`ChildCounts`) | breaks `NeverPastPeriod` |
| `AdmissionBrokenChildFailsAtQuota.cfg` | a child start that fails its step at the quota at once | breaks `FailsOnlyAtTimeout` |

## Child runs of invokes

Decision of the founder (2026-12-15): a workflow step that starts a child run at the run quota waits and
retries, 1 s doubling to 60 s, and fails with `strait.quota_exceeded` only at its own timeout or the run's
deadline; the quota is never passed. The daily and monthly run limits (`PeriodLimit`) are another matter: a child
counts on the runs meter as every run does, and past the limit its step fails at once, since a run that ends frees
no room there. `FailsOnlyAtTimeout` holds both; the run's deadline ends the run
itself, so the model has only the invoke's timeout. Bounds: one fire, one trigger, one workflow trigger, two
children, quota 1, one run that ends.

## Assumptions

- Every source that counts the quota takes the lock; one that does not (a path with no limit)
  has nothing to count.
- The lock timeout turns a long wait into `ErrAdmissionLockBusy` for the API; the model leaves
  timeouts out.

## The key

`store.ProjectAdmissionLockKey` is a 64-bit hash of the project id, split in two int32 for
`pg_advisory_xact_lock(int, int)`. PostgreSQL keeps that lock space apart from the bigint one, which
holds every other advisory lock of the service (the leader locks, the text-hash locks), so a
project's key can only meet another project's. Two projects with one key (a chance of about
1.8e19 to one per pair) wait for each other and nothing more: the lock excludes, it carries no
data, and holders take several keys in key order, so one key held twice is one key. A collision-free
key would need a stable integer per project, a migration that rewrites `projects` and a read on
every trigger; the bound above is what it would buy.
