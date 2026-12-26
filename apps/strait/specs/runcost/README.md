# Run cost

A run that made a call owes its flat cost when it ends. The process that ended it may write the
cost in the background and can be killed first. The promises: a finished run is charged at most
once, and a run whose writer is gone is still charged, or has a row that says it is owed.

| Action | Stands for |
|---|---|
| `SaveResult` | any statement that moves a run to a final state (`store.moveRun`, `store.MoveRuns`, `store.moveRunsSQL`), which carries `runChargeEffect`: the move and either the ledger row and the day's meter (`SettleWithResult`, when no budget or reservation applies) or the row in `run_cost_owed`, one statement. A run that made no call has no `SaveResult` here: it owes nothing |
| `MarkOwed` | only when the debt is written apart from the result (`OwedWithResult = FALSE`, the old shape) |
| `Claim`, `WriteFails` | `usage.RunCostRecorder.record`: the Redis `SetNX` claim `strait:cost_recorded:<run>`, released when the database write fails |
| `Write`, `Record` | `store.SettleCost`: the ledger row `ON CONFLICT (idempotency_key) DO NOTHING`, and the delete of the debt, in one transaction |
| `Kill` | the process dying, at any step (crash test `TestRunCostKilledAfterResult` kills it right after the result) |
| `Sweep` | `usage.RunCostRecorder.SweepOwed`, run every 30 seconds by `cmd/strait` on any node |

`RunCost.cfg` (the debt path) and `RunCostSettled.cfg` (the ledger row written with the result) pass. Each
broken configuration fails:

- `RunCostBroken` (`OwedWithResult = FALSE`): a kill between the result and the debt forgets the
  cost (`NothingForgotten`).
- `RunCostBrokenSweepAsksRedis`: the sweep skips a run whose Redis claim is held, so a claim left by
  a dead writer keeps the cost unwritten for good (`EventuallyRecorded`).
- `RunCostBrokenNoLedgerKey`: without the ledger's unique key a sweep and a slow writer both write
  (`AtMostOnce`).
- `RunCostBrokenSettledNoLedgerKey`: the same, when the result already wrote the row: the recorder
  that runs anyway writes a second one.

Bounds: one run, at most two ledger rows counted. The model assumes that a sweep reaches the run: `SweepOwed`
reads the debts in pages and goes past one that cannot be written, so other runs do not keep it waiting
(`TestSweepOwedGoesPastFailedDebts_USE208`). Left out: the 30 second grace (the sweep may act at
any time in the model, which is stronger), the usage meter and budget counters written with the ledger
row in the same transaction, and the retry loop of the writer.

```sh
cd apps/strait && make specs
```
