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
| `FireLock` | `lockCronAdmission` takes `pg_advisory_xact_lock` for the project |
| `TriggerLockA` | `store.LockAdmission` takes the same advisory lock |
| `TriggerLockR` | `store.LockAdmission` locks the settings row (and the job row) |
| `Count` | `runs.Admission` counts the project's runs on the transaction |
| `Insert` | the run is inserted when the count was under the quota |
| `Commit` | the transaction ends and releases both locks |
| `WorkflowInsert` | the workflow trigger (`store.Queries.TriggerWorkflow`): its run goes in with no lock and no count, unless WorkflowAdmits |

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
