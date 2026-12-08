# Admission lock

A project's run quota has a last free place that a schedule fire and an API trigger can both see.
Each counts the project's runs and inserts one only if the count is under the quota, so they
must count one after the other. The API took the settings row and the fire took an advisory lock,
which exclude only their own kind, and both inserted.

Both now take the project's advisory lock (`store.ProjectAdmissionLockID`) first: the API before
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

## Assumptions

- Every source that counts the quota takes the lock; one that does not (a path with no limit)
  has nothing to count.
- The lock timeout turns a long wait into `ErrAdmissionLockBusy` for the API; the model leaves
  timeouts out.
