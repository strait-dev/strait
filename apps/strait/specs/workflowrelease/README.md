# The release of held workflow runs

The `hold` policy pauses a workflow run whose code version is gone, and a registration that brings the version back
releases it (see [workflowversion](../workflowversion/README.md), promise 7). That model has one run, so its
`Register` releases it at once. This one has several runs and several registrations, and follows the release in
batches. A registration that changes the policy of the workflow from `hold` to `move_on` releases every held run of
the workflow, also those of a version that never comes back: they move on at their next call. A registration may
also set the policy back to `hold`.

A call reads the policy with its run when it starts, and a registration may change it while the call is out. The
end of a call answered with `version_gone` therefore reads the policy again under the lock of the run, with a share
lock of the workflow row: a registration that changes the policy holds that row `FOR NO KEY UPDATE`, so the end and
the change are ordered. An end that commits first is a held run the release of the registration finds; an end that
waited reads the new policy. A registration locks no run in its transaction and releases only after it committed,
so the end, which holds the run and then waits for the workflow, never waits in a cycle with it.

## Promises

1. A registration that ends without a failure leaves no held run (`NoHeldAfterRelease`): it may be the last
   registration of the version, as on a deploy of one instance, and a run it leaves waits for a person.
2. Once the registration that committed last leaves the policy `move_on` and ends without a failure, no run is
   held, of any version (`NoHeldUnderMoveOn`): the policy that held them no longer applies, no registration brings
   their version back, and a call that ends after it does not hold its run, whatever policy it read when it
   started.
3. A pause by a person stays (`PersonPauseStays`).
4. Every held run is released, unless every registration died (`Drains`).

## Rules the code must follow

1. **A release takes batches until one comes back short.** Each batch is a transaction of its own, so the locks
   and ready events of one transaction stay bounded, and the batches before a failure stay committed.
2. **A batch clears `version_held` on every run it locked**, so no later batch finds the same run and the loop ends.
3. **Under `move_on` a registration releases by workflow, not by version.** Every registration of a workflow whose
   policy is `move_on` after it runs the release, so a run that a call held while the change committed, and a
   release that failed, wait only for the next registration.
4. **The end of a `version_gone` call decides with the policy it reads under the lock of the run**
   (store.lockWorkflowVersionGonePolicy, `FOR SHARE` of the workflow row), not with the copy its call read when it
   started.

## What each action stands for

| Action | Code |
|---|---|
| `CallStart(r)` | store.GetWorkflowCallRun reads the run with the policy of its workflow when a call starts |
| `Gone(r)` | store.EndWorkflowCall of a call answered `version_gone`: store.lockWorkflowVersionGonePolicy reads the policy again (workflowVersionGonePolicySQL), the decider decides with it, and under `hold` store.applyWorkflowVersionGone pauses the run and sets version_held; under `move_on` the run stays queued. A run of the version a registration brings back is answered so only before any registration; one of a version that never comes back at any time |
| `PersonPause(r)` | store.PauseWorkflowRun, which sets no version_held |
| `Start(g)` | store.setWorkflowPolicies writes the policy of the registration (`move_on`, `hold` or unchanged), and store.releaseHeldAfterRegistration starts after the registration committed: by version with store.ReleaseHeldWorkflowRuns, or under `move_on` by workflow with store.ReleaseHeldRunsOfWorkflow |
| `Batch(g)` | store.releaseHeldBatch: workflowHeldRunsSQL (by version) or workflowHeldRunsOfWorkflowSQL (by workflow) locks at most releaseBatchSize held runs, workflowReleaseAttemptSQL clears version_held, workflowResumeQueuedSQL queues them, and the announcer sends their ready events, in one transaction |
| `Kill(g)` | the process dies between two batches, or a batch fails and rolls back; the error is logged |

## What the model leaves out

A call that ends with `version_gone` after a registration of the version started its release. The version then
answers, so an endpoint that runs it does not answer so; another endpoint, still on an old build, may. Such a run
waits for the next registration of the version, as before this model. A person's pause of a run whose call is
out is left out too: it is a pause asked for, which the end of the call carries out (specs/workflowcall).

## Configurations

Bounds: runs, registrations, the batch size, kills and pauses by a person, as listed.

| Configuration | Bounds or mutation | Result |
|---|---|---|
| `WorkflowRelease.cfg` | 5 runs, 2 registrations, batches of 2, 1 kill, 1 pause | holds, 8,472 states |
| `WorkflowReleaseMoveOn.cfg` | 4 runs, 2 of them on a version that never comes back, 2 registrations, one of them sets `move_on`, batches of 2, 1 kill, 1 pause | holds, 12,589 states |
| `WorkflowReleaseConform.cfg` | 3 runs, 1 registration, batches of 2; the configuration of the recorded test | holds |
| `WorkflowReleaseFlip.cfg` | 3 runs, 2 of them on a version that never comes back, 3 registrations: `move_on`, back to `hold`, `move_on` again; batches of 2, 1 kill, 1 pause | holds, 21,969 states |
| `WorkflowReleaseLateGoneConform.cfg` | 1 run on a version that never comes back, whose call reads `hold` and ends after 1 registration that sets `move_on`; the configuration of the recorded test | holds |
| `WorkflowReleaseMoveOnConform.cfg` | 3 runs, 2 of them on a version that never comes back, 1 registration that sets `move_on`, batches of 2; the configuration of the recorded test | holds |
| `WorkflowReleaseBroken.cfg` | a registration releases one batch and ends | breaks `NoHeldAfterRelease` |
| `WorkflowReleaseBrokenStaleRead.cfg` | the end of a call decides with the policy its start read, as the code did before | breaks `NoHeldUnderMoveOn` |
| `WorkflowReleaseBrokenMoveOn.cfg` | a registration that sets `move_on` releases only the runs of its own version, as the code did before | breaks `NoHeldUnderMoveOn` |

`TestConform_WFL239_ReleaseHeldWorkflowRunsReleasesEveryBatch` records a release of three runs in batches of two and checks
it with `WorkflowReleaseConform.cfg`.

`TestConform_WFL250_MoveOnReleasesTheRunsHeldOnEveryVersion` records the release of a registration that sets
`move_on` and checks it with `WorkflowReleaseMoveOnConform.cfg`.

`TestConform_WFL253_AVersionGoneEndReadsThePolicyAgain` records a call that reads `hold`, a registration that sets
`move_on` while the call is out, and the end of the call, and checks it with `WorkflowReleaseLateGoneConform.cfg`.
