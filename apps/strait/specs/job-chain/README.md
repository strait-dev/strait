# Job chain model

`JobChain.tla` models a run that chains to another job and ends. The move that ends the run writes
a pending-chain row in its own statement. The process that ended the run starts the chain at once
and deletes the row; a relay starts the chain of every row it finds. A process can die between the
commit and the start.

```sh
cd apps/strait
everystate -config specs/job-chain/JobChain.cfg specs/job-chain/JobChain.tla
```

## Promise

A run that ends with a chained job configured starts that job, and starts it once, however a
process dies between the commit that ends the run and the start of the chained run.

## What each action stands for

| Action | Code |
|---|---|
| `End` | the statement that moves a run to a final state: the `run_chain` effect of `RunMoveEffects`, `runChainEffect` in `internal/store/run_chains.go` |
| `InlineStart` | `OnCompleteTrigger.TriggerOnComplete` and `TriggerOnFailure`, in the worker that ended the run, through `runs.Chain` |
| `InlineFinish` | `OnCompleteTrigger.finish`, which calls `Queries.FinishRunChain` |
| `Crash` | the worker process dying: the intent held only in memory is gone |
| `Start` | `runs.Chain.Enqueue` and `runs.Chain.TriggerWorkflow`, which claim the key `chain:<run id>` |
| `RelayStart` | `ChainRelay.start`, which calls `ChainingCallback.ChainRun` for a row `Queries.ClaimRunChains` returned |
| `RelayFinish` | `ChainingCallback.ChainRun` finishing the row through `OnCompleteTrigger.finish` |

## Configurations

| File | Model | Checks | Result today |
|---|---|---|---|
| `JobChain.cfg` | the code: a row written with the move, and a keyed start | `TypeOK`, `StartsAtMostOnce`, `EndedRunChains` | holds, 19 distinct states |
| `JobChainBroken.cfg` | the move writes no row, as before the change | `EndedRunChains` | violated: a crash after the commit loses the chain |
| `JobChainBrokenNoKey.cfg` | a start claims no key | `StartsAtMostOnce` | violated: the inline start and the relay both start the chain |

Bounds: one run, two crashes. `EndedRunChains` assumes weak fairness of the steps, which holds
while a relay runs on some node.

## Left out

- The grace before a row is due, the lease of a claim and the backoff of a failed start. They
  decide when the relay acts, not whether the chain starts once.
- A start the engine refuses for good (a limit, a missing target, a project that does not accept
  runs). The row is deleted without a chained run; the unit and integration tests cover it.
- A row the relay gives up on after its last attempt. The row stays with `failed_at` set and
  shows in `strait_scheduler_chain_relay_failed`.
