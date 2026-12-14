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

A run that ends with a chained job or pipeline configured starts it, and starts it once: however a
process dies between the commit that ends the run and the start of the chained run, and however
long a start stalls, so that the relay starts the chain while the first start is still running.

## What each action stands for

| Action | Code |
|---|---|
| `End` | the statement that moves a run to a final state: the `run_chain` effect of `RunMoveEffects`, `runChainEffect` in `internal/store/run_chains.go` |
| `ClaimAndCreate` | `runs.Chain.Enqueue`: the key `chain:<run id>` is claimed in the transaction that inserts the chained job run |
| `Claim` | `runs.Chain.TriggerPipeline`: `ClaimTriggerKey` commits, taking over a claim that names no run |
| `Create` | `pipelines.PipelineEngine.TriggerPipeline` creating the run, then `SetTriggerKeyRun` naming it on the key. `Queries.CreatePipelineRun` refuses a second run of the same source run with `domain.ErrChainAlreadyStarted` (`idx_pipeline_runs_chain_source`) |
| `InlineFinish` | `OnCompleteTrigger.finish`, which calls `Queries.FinishRunChain` |
| `Crash` | the worker process dying: the intent held only in memory is gone |
| `RelayFinish` | `ChainingCallback.ChainRun` finishing the row through `OnCompleteTrigger.finish` |

The starters are the process that ended the run (`inline`) and two relay passes (`relay1`,
`relay2`). The second relay pass stands for a claim whose lease ran out while the first start was
still running, or a stalled inline start meeting the first relay pass.

## Configurations

| File | Model | Checks | Result today |
|---|---|---|---|
| `JobChain.cfg` | a chained job: a row written with the move, a keyed start that is one step | `TypeOK`, `StartsAtMostOnce`, `EndedRunChains` | holds, 57 distinct states |
| `JobChainPipeline.cfg` | a chained pipeline: a keyed start of two steps, and the unique index on the source run | `TypeOK`, `StartsAtMostOnce`, `EndedRunChains` | holds, 247 distinct states |
| `JobChainBroken.cfg` | the move writes no row, as before the change | `EndedRunChains` | violated: a crash after the commit loses the chain |
| `JobChainBrokenNoKey.cfg` | a start claims no key | `StartsAtMostOnce` | violated: the inline start and the relay both start the chain |
| `JobChainBrokenPipelineStall.cfg` | a chained pipeline without the unique index | `StartsAtMostOnce` | violated: the relay takes over the claim of a stalled inline start and both create a run |

Bounds: one run, three starters, two crashes. `EndedRunChains` assumes weak fairness of the
steps, which holds while a relay runs on some node.

## Left out

- The grace before a row is due, the lease of a claim and the backoff of a failed start. They
  decide when the relay acts, not whether the chain starts once.
- A start the engine refuses for good (a limit, a missing target, a project that does not accept
  runs). The row is deleted without a chained run; the unit and integration tests cover it.
- A row the relay gives up on after its last attempt. The row stays with `failed_at` set and
  shows in `strait_scheduler_chain_relay_failed`.
