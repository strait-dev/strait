# A bundle applied to a project

A bundle is one file with the environments, jobs, pipelines, webhook subscriptions and schedules of a project. An apply writes all of
it, while other callers write the same project: a second apply, the single create, update and delete routes, and the
promote or rollback of a deployment, which applies the bundle in its manifest.

The apply is `applyBundle` in `internal/rest/bundle_apply.go` (BUN-049 to 061). A promote or a rollback of a deployment whose
manifest is a bundle is `moveDeploymentWithBundle` in `internal/rest/deployment_versions.go` (BUN-076). The model also has the
sweep that deletes old deployments (BUN-075), because it must not take the one a rollback goes to.

## Promises

| Property | Meaning |
|---|---|
| `AppliedIsSeen` | Until the commit of an apply, each resource it names stands as the dry run had read it. So what changed is the diff the caller saw (BUN-053) |
| `AllOrNothing` | An apply that succeeded has its whole bundle in the project at its commit. One that was refused, failed or was killed left nothing (BUN-054, BUN-055) |
| `ActiveIsApplied` | The active deployment is the one whose bundle was applied last, at every moment (BUN-076) |
| `ReplacedIsNamed` | A promote names the deployment it replaced |
| `OneLabel` | Two environment labels never have an active bundle at the same time, because each bundle covers the whole project |
| `RollbackStays` | A sweep never deletes the active deployment of a label, the one its rollback goes to, or the one a rollback took its place from (BUN-075) |
| `JobsExist` | No pipeline runs a job that is not there |
| `UpdateKeepsTheRest` | A single update changes only what it was asked to change, and never puts back what it read before an apply |
| `EventWithApply` | An apply that others can see has its `bundle.applied` event and its audit entries (BUN-060) |
| `EveryCallEnds` | Every call is answered: no two calls wait for each other |

## Rules the code must follow

1. **One lock for each project.** It is an advisory lock that lasts until the transaction ends. An apply, a promote and a
   rollback take it alone. The single routes share it, so they wait for an apply and not for each other.
2. **It is the first lock of the transaction**, before a row and before the locks of the limits, the environment tree, the
   pipeline graph and the deployment rows.
3. **The diff is computed again in a statement after the one that takes the lock.** A statement that waits for the lock reads
   the project as it was before the wait.
4. **The checksum covers what stands now**: for each change the resource, the old value and the new one. With only the resource and
   its action, an update of another definition would have the same checksum. A value the diff hides, such as a redacted URL,
   counts too, by a keyed hash. The value of a stored variable does not count, because no read has it.
5. **Everything in one transaction**: the resources, the deployment rows, the event and the audit entries. Cache and worker
   updates run after the commit.
6. **A single update checks that the row is still the one it read**, or reads it again after it has the lock. A lock alone is not
   enough, because the handlers read the row before any transaction. Each update compares `updated_at`, or the version, and
   answers `store.ErrRowChanged`; `api.editRow` then runs the edit again under `store.LockForEdit`, which takes the shared lock
   of the project before the row ([row-edit](../row-edit/README.md)).
7. **Every writer of a field that a bundle holds takes the lock**, not only the three single routes: the batch create, the clone,
   the batch enable, the endpoint update, the publish of a pipeline draft, and the jobs that lower a project to its limits.
8. **A promote of a bundle looks for the active bundle of another label after it has the lock**, and is refused when there is
   one. The same look before the lock would let two labels pass.
9. **A promote writes the name of the one it replaced, and a rollback leaves that name alone.** So each rollback of a chain
   goes one further back.
10. **Schedules come last and in the order of their ids.** A schedule needs its target, so it comes after every other kind,
    and `bundle.Diff` lists the stored ones in the order of their ids. The schedule leader and every other writer lock
    several schedules in that order ([schedule-edits](../schedule-edits/README.md)), and the target of a schedule before
    the schedule, which `CreateSchedule` and `UpdateSchedule` do.
11. **The sweep shares the lock.** Its statement chooses the rows from one snapshot and then waits for the row locks. Without
    the project lock, a promote could commit in between and make a chosen deployment the one its rollback goes to.

## What each action stands for

| Action | Code |
|---|---|
| `See` | `handleCheckBundle` in `internal/rest/bundle_routes.go`, through `diffBundle`, `bundle.Diff` and `bundle.Checksum` |
| `LockWhole`, `Compare`, `CompareEarly` | `LockProjectConfig`, then `diffBundle` and `requireBundleAsSeen`, in `applyBundle`. `CompareEarly` is only in a Broken configuration |
| `Write`, `Commit`, `Fails` | `writeAll` in the order of `DependencyOrder`, `finish` with the event and the audit entries, the commit, and a check, a limit, an outage or a kill that ends it. The promote part of `Commit` is `promoteDeploymentVersion`, `internal/store/deployment_versions.go`, for `PromoteDeploymentVersionScoped` and `RollbackDeploymentVersionScoped` |
| `Promotable` | `getOtherBundleLabel` in `internal/store/deployment_versions.go`, and the deployment that is not found |
| `LockSweep`, `Look`, `Delete` | `DeleteRetainedDeployments` in `internal/store/deployment_versions.go`: `changeConfig`, the rows that `retainedDeployment` chooses, and the delete, which looks again at `promoted_at` of the row itself |
| `SayLater` | the event after the commit; only in a Broken configuration |
| `Ask` | `handleCreateJob`, `handleUpdateJob`, `handleDeleteJob`, `handleCreatePipeline`, `handleUpdatePipeline`, `handleDeletePipeline` and the routes of environments and webhook subscriptions: they read the row and change a copy before any transaction |
| `LockSingle` | `shareProjectConfig` in `internal/store/project_config_lock.go`, which every write of the configuration calls first, `LockForEdit` for the second try of an edit, and `shareProjectConfig` in `internal/rest/project_config.go` for a route that takes the lock of a limit before it writes and for webhook subscriptions |
| `WriteSingle`, `CommitSingle` | `CreateJob`, `UpdateJob`, `DeleteJob`, `CreatePipeline`, `PublishPipeline`, `DeletePipeline`. The locks of the rows are `pipelineStepJobs` for the jobs of a pipeline, and `FOR UPDATE` on the row. The checks are the unique slug, the version of a job, and `checkJobUnused` |
| `RowsEarly` | a route that locks its row first; only in a Broken configuration |

## Configurations

| Configuration | What it is | Result |
|---|---|---|
| `BundleApply.cfg` | two applies of different bundles and one single call of any kind | hold, 16,855 states |
| `BundleApplyWhole.cfg` | one apply and two single calls | hold, 24,093 states |
| `BundleApplySingles.cfg` | one apply that names only the pipeline, and two single calls | hold, 21,888 states |
| `BundleApplyPromote.cfg` | a promote, a rollback, an apply and a single call | hold, 97,664 states |
| `BundleApplyLabels.cfg` | a promote, a rollback, a promote for a second label and a sweep | hold, 4,265 states |
| `BundleApplyBrokenLabel.cfg` | a promote does not look at the other labels | breaks `OneLabel` |
| `BundleApplyBrokenSweep.cfg` | the sweep does not take the lock | breaks `RollbackStays` |
| `BundleApplyBroken.cfg` | the checksum is compared before the lock | breaks `AppliedIsSeen` |
| `BundleApplyBrokenApply.cfg` | an apply does not take the lock | breaks `AppliedIsSeen` |
| `BundleApplyBrokenCreate.cfg`, `BundleApplyBrokenUpdate.cfg`, `BundleApplyBrokenDelete.cfg` | that single route does not take the lock | breaks `AppliedIsSeen` |
| `BundleApplyBrokenDeleteJob.cfg` | the delete of a job does not take the lock | breaks `JobsExist` |
| `BundleApplyBrokenPromote.cfg` | a promote does not take the lock | breaks `AllOrNothing`: the project ends with a part of each deployment |
| `BundleApplyBrokenPromoteReplaced.cfg` | the same | breaks `ReplacedIsNamed` |
| `BundleApplyBrokenPromoteTwoCommits.cfg` | the promote commits before the apply | breaks `ActiveIsApplied` |
| `BundleApplyBrokenChecksum.cfg` | the checksum covers the resource and its action | breaks `AppliedIsSeen` |
| `BundleApplyBrokenTwoCommits.cfg` | each resource has a transaction of its own | breaks `AllOrNothing` |
| `BundleApplyBrokenEventLater.cfg` | the event is written after the commit | breaks `EventWithApply` |
| `BundleApplyBrokenStaleUpdate.cfg` | a single update writes its old copy without a check | breaks `UpdateKeepsTheRest` |
| `BundleApplyBrokenRowFirst.cfg` | a single route locks its row before the lock of the project | breaks `EveryCallEnds` |

## Not in the model

- One job and one pipeline that runs it stand for all kinds. An environment and its jobs relate in the same way, and so
  do a schedule and its target. A webhook subscription has no row that depends on it.
- The schedule leader. It takes no lock of the project and reads no bundle, so the order of rule 10 is what keeps it and an
  apply apart.
- A row is two fields: the one a single update changes, and the rest.
- A deployment whose manifest is not a bundle: it is promoted and nothing is applied. A project uses it to free a label.
- A project with deployments of several environments for one label. A promote by a project-wide key replaces all of them, and
  names the one of its own environment.
- The ninety days: every deployment of the model is old. An active deployment of before `replaced_deployment_id` names none.
- Permissions, limits and the size of a bundle, which are checked before the first write.
- The same request sent twice with one `Idempotency-Key`: [request-keys](../request-keys/README.md).
- The caches and the workers, which hear of an apply after its commit.

## Run

```sh
cd apps/strait
scripts/check-specs.sh bundle-apply
```
