# Chaining

One run that chains to a workflow: the intent written when it ends, the consumers that claim it,
crashes, and a dead-letter replay that ends the run a second time.

## What each action stands for

| Action | Code |
|---|---|
| `End` | a final state change: `store.runChainEffect`, part of `store.RunMoveEffects` |
| `Claim` | `store.ClaimRunChains` |
| `Expire` | the claim's lease, or the backoff of `store.RetryRunChain`, passing |
| `Load` | `worker.Chainer.start` reading the run |
| `Start` | `store.CreateWorkflowRunBootstrap`, which claims the chain's key with the run |
| `Done` | `store.FinishRunChain`, fenced on the claimed generation |
| `Replay` | a dead-letter replay of the run |

A chain to a job takes the same shape: the queue claims the key in the transaction that inserts the
run.

`AtMostOneChild`: the target is started once. `EventuallyStarted`: a run that stays ended gets its
target.

| Configuration | Broken form |
|---|---|
| `ChainingBroken.cfg` | the intent is written after the final commit, by the process that ended the run |
| `ChainingBrokenKey.cfg` | the key is claimed before the workflow run is created |
| `ChainingBrokenFence.cfg` | a consumer deletes whatever intent is there |

Bounds: two consumers, two ends of the run, two crashes or transient errors. Not modelled: the
attempt cap after which a chain is given up, refusals, a job with several targets, and the 24 hour
life of the key.

Run: `make specs`.
