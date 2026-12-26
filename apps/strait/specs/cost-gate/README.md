# A job step behind a cost gate

## Promise

A step whose cost was approved, by a person or by its timeout, runs its job exactly once and is not asked
about again. A rejected one never runs.

## What each action stands for

| Action | Code |
|---|---|
| `Start` | `StepCallback.startReady` (`internal/pipelines/advance.go`) and `PipelineEngine.holdAtCostGate` (`internal/pipelines/engine_steps.go`), also from `StepCallback.ResumePipelineRun` and `StepCallback.ReconcilePipelineRun` |
| `Approve` | `StepCallback.resolveApprovals` (`internal/pipelines/approvals.go`) in the transaction of the answer or of the expiry: `releaseGates` clears the start time of the step, and `startAllReady` starts it when the run is not paused and no limit holds it |
| `Progress`, `Kill` | a decision that commits before the step moves, and a process that dies in between; nothing in the code |
| `Reject` | the same transaction, with the step failed |
| `Block`, `Unblock` | a pause and a resume, or another step that takes and frees the place |

The lock of the run orders these transactions, so each is one step here.

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/cost-gate
everystate CostGate.tla                                       # exit 0
everystate -config CostGateBroken.cfg CostGate.tla            # exit 12, NotStranded
everystate -config CostGateBrokenForgets.cfg CostGate.tla     # exit 12, AskedOnce
```

## Bounds and limits

One step, one block of its run and one kill. The end of the job and the steps after it are in
[steptransition](../steptransition/README.md), and a decision against an expiry is in
[approval](../approval/README.md).
