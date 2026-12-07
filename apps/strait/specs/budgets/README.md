# Cost budgets

A model of one cost budget with `on_breach = hold`, shared by several runs: their claims, the
reservation each claim takes, a check that fails, the cost write that settles a reservation, held
runs, and the two ways a hold is released.

## Promise

Concurrent runs against one budget pass it by less than the price of one run, a run's cost is
counted once (as a reservation or as spend, never both), and every hold is released at most once.
A run whose budget check fails is not called.

Two things can take spend further, and the invariant names them: a person approving a held run,
and a claim holder that lost its run (it stalled and the reaper requeued the run) and still
records the cost of the call it had made.

## Run it

From `apps/strait`:

```sh
everystate -workers auto specs/budgets/Budgets.tla                                              # passes
everystate -workers auto -config specs/budgets/BudgetsBroken.cfg specs/budgets/Budgets.tla      # must fail
```

## What each action stands for

| Action | Code |
|---|---|
| `Claim` | the queue claim (`internal/queue/pgque_claim.go`). |
| `AdmitLock` | `store.Queries.LockCostBudgets`: `pg_advisory_xact_lock` on the organization and the project. |
| `AdmitRead` | `store.Queries.SumCostUse`: one statement sums the ledger and the counted reservations. |
| `AdmitWrite` | `usage.Budgets.Admit` (`internal/usage/budget_admission.go`): `store.Queries.ReserveRunCost`, or the move to `paused` with `store.Queries.OpenCostHold`, in the transaction that holds the lock. |
| `AdmitFail` | a database error in `usage.Budgets.Admit`: `worker.Executor.deferRun` queues the run again with a delay, and a failed requeue leaves it claimed for the reaper. |
| `Settle` | `store.Queries.SettleCost`, called by `usage.CostPGStore.RecordCostEvent` with the budget lock held: the ledger row (one per run), the meter, and the reservation delete in one transaction. |
| `Finish`, `Cancel` | the run's final move (`internal/worker`, `internal/api`). |
| `Lose`, `StraySettle` | the reaper requeueing a run whose holder died or went silent, and the silent holder recording the cost later. |
| `SweepList` | `store.Queries.ListOpenCostHolds`. |
| `SweepLock`, `SweepRead`, `SweepWrite` | `usage.Budgets.ReleaseHeld`: per run, one transaction that takes the lock, closes the open hold (`store.Queries.CloseCostHold`), moves the run to `queued` and reserves for its next claim. |
| `Approve` | `usage.Budgets.Approve`. |
| `Raise` | a budget change, or a new period. |
| `Resume` | `POST /v1/runs/{runID}/resume`: the next claim is checked again. |

## What the guards are for

| Configuration | Without the guard | Fails |
|---|---|---|
| `BudgetsBroken.cfg` (`UseLock`) | two claims read the same room | `NoOverspend` |
| `BudgetsBrokenTwoReads.cfg` (`OneSnapshot`) | a cost that settles between the two reads is counted nowhere | `NoOverspend` |
| `BudgetsBrokenSettle.cfg` (`AtomicSettle`) | a settled cost is also still reserved | `CountedOnce` |
| `BudgetsBrokenFinishing.cfg` (`CountFinishing`) | a run that ended frees its room before its cost lands | `NoOverspend` |
| `BudgetsBrokenRelease.cfg` (`ReleaseCas`) | a hold is released twice | `ReleasedOnce` |
| `BudgetsBrokenFailOpen.cfg` (`FailClosed`) | a run whose check failed is called with nothing reserved | `NoOverspend` |

## Bounds and assumptions

`Budgets.cfg`: 3 runs of price 2 against a budget of 3, 2 releasing processes, 1 lost claim,
1 cancel, 1 approval, 1 raise, 1 ordinary resume, no failed check. `BudgetsFailedCheck.cfg` adds
1 failed check, with 1 releasing process and no ordinary resume; checking both together takes
several minutes for the same result.

- A finished run's reservation counts for a grace period (`usage.BudgetCostGrace`). The model
  assumes the cost write lands inside it.
- The model has one budget. Several budgets add no new interleaving: one lock covers the
  organization's budgets and one the project's, always taken in that order.
- The model has no time: a run queued again after a failed check may be claimed at once. The
  growing delay `deferRun` sets between those claims only removes behaviors the model allows.
- Cost a running run reports about itself is not modeled. Nothing reserves it, so it can take a
  day or month budget past its limit by what the running runs report. Its stop of the run takes
  the same lock and writes the same hold as `AdmitWrite`.
- A run's price is fixed. Reserving less than a run later costs would raise the bound by the
  difference.
