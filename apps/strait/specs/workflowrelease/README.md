# The release of held workflow runs

The `hold` policy pauses a workflow run whose code version is gone, and a registration that brings the version back
releases it (see [workflowversion](../workflowversion/README.md), promise 7). That model has one run, so its
`Register` releases it at once. This one has several runs and several registrations, and follows the release in
batches. A registration that changes the policy of the workflow from `hold` to `move_on` releases every held run of
the workflow, also those of a version that never comes back: they move on at their next call.

## Promises

1. A registration that ends without a failure leaves no held run (`NoHeldAfterRelease`): it may be the last
   registration of the version, as on a deploy of one instance, and a run it leaves waits for a person.
2. A registration that sets `move_on` and ends without a failure leaves no held run of any version
   (`NoHeldUnderMoveOn`): the policy that held them no longer applies, and no registration brings their version
   back.
3. A pause by a person stays (`PersonPauseStays`).
4. Every held run is released, unless every registration died (`Drains`).

## Rules the code must follow

1. **A release takes batches until one comes back short.** Each batch is a transaction of its own, so the locks
   and ready events of one transaction stay bounded, and the batches before a failure stay committed.
2. **A batch clears `version_held` on every run it locked**, so no later batch finds the same run and the loop ends.
3. **Under `move_on` a registration releases by workflow, not by version.** Every registration of a workflow whose
   policy is `move_on` after it runs the release, so a run that a call held while the change committed, and a
   release that failed, wait only for the next registration.

## What each action stands for

| Action | Code |
|---|---|
| `Gone(r)` | store.applyWorkflowVersionGone with `hold`: the run is paused and version_held is set, while the version does not answer |
| `PersonPause(r)` | store.PauseWorkflowRun, which sets no version_held |
| `Start(g)` | store.setWorkflowPolicies writes the policy of the registration, and store.releaseHeldAfterRegistration starts after the registration committed: by version with store.ReleaseHeldWorkflowRuns, or under `move_on` by workflow with store.ReleaseHeldRunsOfWorkflow |
| `Batch(g)` | store.releaseHeldBatch: workflowHeldRunsSQL (by version) or workflowHeldRunsOfWorkflowSQL (by workflow) locks at most releaseBatchSize held runs, workflowReleaseAttemptSQL clears version_held, workflowResumeQueuedSQL queues them, and the announcer sends their ready events, in one transaction |
| `Kill(g)` | the process dies between two batches, or a batch fails and rolls back; the error is logged |

## What the model leaves out

A call that ends with `version_gone` after a registration of the version started its release. The version then
answers, so an endpoint that runs it does not answer so; another endpoint, still on an old build, may. Such a run
waits for the next registration of the version, as before this model. In the same way a call that read `hold`
before a change to `move_on` committed may hold its run after the release of that registration; the next
registration of the workflow releases it.

## Configurations

Bounds: runs, registrations, the batch size, kills and pauses by a person, as listed.

| Configuration | Bounds or mutation | Result |
|---|---|---|
| `WorkflowRelease.cfg` | 5 runs, 2 registrations, batches of 2, 1 kill, 1 pause | holds, 938 states |
| `WorkflowReleaseMoveOn.cfg` | 4 runs, 2 of them on a version that never comes back, 2 registrations, one of them sets `move_on`, batches of 2, 1 kill, 1 pause | holds, 621 states |
| `WorkflowReleaseConform.cfg` | 3 runs, 1 registration, batches of 2; the configuration of the recorded test | holds |
| `WorkflowReleaseMoveOnConform.cfg` | 3 runs, 2 of them on a version that never comes back, 1 registration that sets `move_on`, batches of 2; the configuration of the recorded test | holds |
| `WorkflowReleaseBroken.cfg` | a registration releases one batch and ends | breaks `NoHeldAfterRelease` |
| `WorkflowReleaseBrokenMoveOn.cfg` | a registration that sets `move_on` releases only the runs of its own version, as the code did before | breaks `NoHeldUnderMoveOn` |

`TestConform_WFL239_ReleaseHeldWorkflowRunsReleasesEveryBatch` records a release of three runs in batches of two and checks
it with `WorkflowReleaseConform.cfg`.

`TestConform_WFL250_MoveOnReleasesTheRunsHeldOnEveryVersion` records the release of a registration that sets
`move_on` and checks it with `WorkflowReleaseMoveOnConform.cfg`.
