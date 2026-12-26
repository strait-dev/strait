# Pipeline canary

One active pipeline canary, moved by hand (`PATCH` and rollback) and by the health evaluator of
every replica. The evaluator takes no leader lock: it reads the canary, judges the target
version's runs, and writes only if the row is still the one it read. The write and its Record
entry commit in one transaction.

| Configuration | Expected |
|---|---|
| `PipelineCanary.cfg` | passes |
| `PipelineCanaryBroken.cfg` | violates `NoStaleMove`: the write asks only that the canary is active, so a step computed before an operator's change replaces it |
| `PipelineCanaryBrokenSplitRecord.cfg` | violates `NoLostEntry`: the entry is a second commit, so a crash between the two leaves a move nothing records |

## What each action stands for

| Action | Code |
|---|---|
| `OperatorSet` | `UpdateCanaryDeploymentTraffic`, then `CompleteCanaryDeployment` at 100 percent (`internal/rest/pipeline_canary.go`) |
| `OperatorRollback` | `CompleteCanaryDeployment` with `rolled_back`, which also sets the traffic to zero |
| `Read` | `ListDueCanaryDeployments` (`internal/store/canary_deployments.go`) |
| `Apply` | `CanaryEvaluator` (`internal/pipelines/canary_evaluator.go`) calling `MoveCanaryDeployment`, which appends the entry in the same transaction; a hold writes nothing |
| `Record`, `Crash` | nothing in the code: they exist only with `Atomic` off |

## What the model leaves out

- The health numbers: any read may end in a promotion or a rollback.
- The interval: an evaluator may read at any time, which allows more orders than the code does.
- The two statements of a `PATCH` to 100 percent are one step. The evaluator reads no canary that
  changed within the last 30 seconds, so it does not read between them.
