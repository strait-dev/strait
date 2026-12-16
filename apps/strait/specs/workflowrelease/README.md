# The release of held workflow runs

The `hold` policy pauses a workflow run whose code version is gone, and a registration that brings the version back
releases it (see [workflowversion](../workflowversion/README.md), promise 7). That model has one run, so its
`Register` releases it at once. This one has several runs and several registrations, and follows the release in
batches.

## Promises

1. A registration that ends without a failure leaves no held run (`NoHeldAfterRelease`): it may be the last
   registration of the version, as on a deploy of one instance, and a run it leaves waits for a person.
2. A pause by a person stays (`PersonPauseStays`).
3. Every held run is released, unless every registration died (`Drains`).

## Rules the code must follow

1. **A release takes batches until one comes back short.** Each batch is a transaction of its own, so the locks
   and ready events of one transaction stay bounded, and the batches before a failure stay committed.
2. **A batch clears `version_held` on every run it locked**, so no later batch finds the same run and the loop ends.

## What each action stands for

| Action | Code |
|---|---|
| `Gone(r)` | store.applyWorkflowVersionGone with `hold`: the run is paused and version_held is set, while the version does not answer |
| `PersonPause(r)` | store.PauseWorkflowRun, which sets no version_held |
| `Start(g)` | store.releaseHeldAfterRegistration, after the registration committed |
| `Batch(g)` | store.releaseHeldBatch: workflowHeldRunsSQL locks at most releaseBatchSize held runs, workflowReleaseAttemptSQL clears version_held, workflowResumeQueuedSQL queues them, and the announcer sends their ready events, in one transaction |
| `Kill(g)` | the process dies between two batches, or a batch fails and rolls back; the error is logged |

## What the model leaves out

A call that ends with `version_gone` after a registration of the version started its release. The version then
answers, so an endpoint that runs it does not answer so; another endpoint, still on an old build, may. Such a run
waits for the next registration of the version, as before this model.

## Configurations

Bounds: runs, registrations, the batch size, kills and pauses by a person, as listed.

| Configuration | Bounds or mutation | Result |
|---|---|---|
| `WorkflowRelease.cfg` | 5 runs, 2 registrations, batches of 2, 1 kill, 1 pause | holds, 938 states |
| `WorkflowReleaseConform.cfg` | 3 runs, 1 registration, batches of 2; the configuration of the recorded test | holds |
| `WorkflowReleaseBroken.cfg` | a registration releases one batch and ends | breaks `NoHeldAfterRelease` |

`TestConform_WFL239_ReleaseHeldWorkflowRunsReleasesEveryBatch` records a release of three runs in batches of two and checks
it with `WorkflowReleaseConform.cfg`.
