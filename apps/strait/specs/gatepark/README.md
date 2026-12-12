# Runs behind an endpoint gate

A model of the runs of one endpoint behind its gate, the circuit breaker and the health score
together: claims, refusals that park the run, the one probe a closed gate is owed, the calls that
open and close the gate, a worker dying before its call, and the release.

## Promise

A run ends `dead_letter` only after making every call it is allowed, whatever the endpoint does
and for however long. A closed gate never has two released probes waiting. Once the endpoint stops
failing, no run stays behind the gate.

## Run it

From `apps/strait`:

```sh
npx everystate -workers auto specs/gatepark/GatePark.tla    # passes
```

Each of these must fail:

| Configuration | What it takes away | Fails on |
|---|---|---|
| `GateParkBroken.cfg` | releasing a probe while the gate is closed | `EveryRunEnds` |
| `GateParkBrokenBudget.cfg` | a refusal costing nothing: it spends a budget, as a snooze did | `NoUncalledDeadLetter` |
| `GateParkBrokenProbes.cfg` | waiting for the released probe to be claimed before the next | `OnePendingProbe` |

## What each action stands for

| Action | Code |
|---|---|
| `Claim` | the queue claim, which deletes the run's `run_parked` row. |
| `Refuse` | `Executor.holdAtGate` and `PgQueQueue.ParkBehindGate` (`internal/queue/pgque_gate.go`): one transaction that queues the run on the same attempt and parks it with its gate. |
| `TakeProbe` | `HealthScorer.ClaimProbe` (`internal/worker/health_score.go`) after `CanDispatchEndpoint` closed a cooled circuit. |
| `Call` | the dispatch and the circuit and health writes of its result (`internal/worker/executor_signals.go`). |
| `Crash` | a worker dying between the claim and the call, and stale run recovery. |
| `Cooldown` | `half_open_until` passing, or the health row going a cooldown without a probe. |
| `SweepClosed` | `PgQueQueue.ReleaseGatedRuns` with the verdict `probe` (`gateProbeSQL`). |
| `SweepOpen` | `PgQueQueue.ReleaseGatedRuns` with the verdict `open` (`gateOpenSQL`, then `queue_release_parked`). |
| `Recover`, `Fail` | the customer's endpoint. |

## Bounds

3 runs, 2 calls each, 1 outage, 1 crash.

## What it leaves out

Job concurrency limits: an opened gate hands its runs to the limit parking, which
[returnbatch](../returnbatch/README.md) covers. The circuit's failure threshold and the score
arithmetic: one failure closes the model's gate. A worker dying after its call. Start deadlines, so
a run held behind a gate does not expire here. Runs that stop calling the endpoint they were gated
on, which the release opens after five cooldowns of silence.

## Run moves

`RunMovesLegal` checks every step of the run state against the move table of `internal/domain`, taken from [RunFSM](../common/README.md). `state` takes the real names except `dead`, which stands for `dead_letter` or `failed` (the dead-letter queue turning a run away).
