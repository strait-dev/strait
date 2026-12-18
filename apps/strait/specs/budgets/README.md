# Cost budgets

A model of one cost budget with `on_breach = hold`, shared by several runs. The budget keeps its
use in a counter row (spent, reserved) next to the ledger. The model has the claims and the
reservation each takes, a check that fails, the cost write that settles a reservation, claim
holders that crash or stall between the two, the expiry of reservations that no longer count, the
seeding of the counter row from the ledger, held runs, and the two ways a hold is released.

## Promise

Concurrent runs against one budget pass it by less than the price of one run. A run's cost is
counted once (as a reservation or as spend, never both), and the counter row always says what the
ledger and the reservation rows say. Every hold is released at most once. A run whose budget check
fails is not called, and a run is held only when the counted use has reached the limit. A pause that a
person made is ended by a person, not by a budget that has room (`PersonPauseKept`).

Two things can take spend further, and `NoOverspend` names them: a person approving a held run,
and a claim holder that lost its run (it stalled and the reaper requeued the run) and still
records the cost of the call it had made.

## Run it

From `apps/strait`:

```sh
everystate -workers auto specs/budgets/Budgets.tla                                              # passes
everystate -workers auto -config specs/budgets/BudgetsBroken.cfg specs/budgets/Budgets.tla      # must fail
```

## What each action stands for

Every writer takes the budget owner's seed lock shared (`pg_advisory_xact_lock_shared` on the
organization, or the project when it has none) and the run's lock before it touches rows.

| Action | Code |
|---|---|
| `Claim` | the queue claim (`internal/queue/pgque_claim.go`). |
| `AdmitDecide` | `usage.Budgets.Admit` (`internal/usage/budget_admission.go`): `store.Queries.ReserveCostBudgets` takes each budget's admission lock, organization first, and adds the reservation only if every budget has room (the counter row plus its shards), in one transaction. On a refusal, one transaction expires the rows that no longer count (`store.Queries.ExpireCostReservations`), asks again, and holds the run (`paused`, `store.Queries.OpenCostHold`) or reports the block. |
| `AdmitFail` | a database error in `usage.Budgets.Admit`: `worker.Executor.deferRun` queues the run again with a delay, and a failed requeue leaves it claimed for the reaper. |
| `Settle` | `store.Queries.SettleCost`: the ledger row (one per run), the meter, `spent` on the counter and the reservation delete in one transaction. The triggers `billing_cost_events_count_insert` and `cost_reservations_count_delete` add the amounts to the budget's shard row for the connection; the counter is the counter row plus its shards (migration `000059`). |
| `Finish`, `Cancel` | the run's final move (`internal/worker`, `internal/api`). |
| `Die`, `Lose`, `StraySettle` | the process dying between the reservation and the cost write, the reaper requeueing a run whose holder died or went silent, and the silent holder recording the cost later. |
| `Lapse` | `usage.BudgetCostGrace` passing after a run ended. |
| `Expire` | `store.Queries.DeleteStaleCostReservations`, run by `usage.Budgets.ReleaseHeld`, and `store.Queries.ExpireCostReservations` before a refusal. |
| `SeedRead`, `SeedWrite` | `store.Queries.SeedCostBudgetCounters`: the seed lock exclusive, then the ledger and reservation sums, then the row. Migration `000023` fills the rows of existing budgets the same way. |
| `Invalidate` | a new day or month, or a timezone change: the row no longer covers the current window and is seeded again. |
| `SweepList` | `store.Queries.ListOpenCostHolds`. |
| `SweepRelease` | `usage.Budgets.ReleaseHeld`: per run, one transaction that closes the open hold (`store.Queries.CloseCostHold`), moves the run to `queued` and reserves for its next claim only if there is room. A hold that is over (`domain.CostHold.Holds`) is closed and its run is left as it is. |
| `Approve` | `usage.Budgets.Approve`: the same, reserving whatever the room. |
| `Raise` | a budget change. |
| `Resume` | `POST /v1/runs/{runID}/resume`: the next claim is checked again. The hold stays open, also when that claim is admitted, until a sweep closes it. |
| `Pause` | `POST /v1/runs/{runID}/pause` on a running job run. It writes no hold. |
| `PauseHeld` | `POST /v1/workflow-runs/{runID}/pause` on a run that a budget holds (`store.Queries.PauseWorkflowRun`): the hold is closed and the run stays `paused`. The route of job runs still answers 200 and stores nothing, which is `BudgetsBrokenHeldPause.cfg`. |

## Workflow runs

Decision of the founder (2026-12-15): cost budgets hold workflow runs too. Each claim of a workflow run is one
call. The executor admits it at the claim (`worker.Executor.admitWorkflowCall`, then `usage.Budgets.Admit` with
`RunClaim.WorkflowID`), which reserves, holds or refuses as for a job run. The end of the call
(`store.Queries.EndWorkflowCall` with `WorkflowCallEnd.Charge`, `settleWorkflowCallSQL`) writes the ledger row of
that call, keyed by run and claim (`strait:cost_recorded:<run>:<claim>`), adds it to the `compute_cost` meter and
deletes the reservation of that claim, in the transaction that moves the run. A call whose claim is gone settles
nothing: its reservation stops counting and expires (`WfCallLate`). A per-run budget sums the calls of the run.

| Action | Code |
|---|---|
| `WfSkipAdmit` | the code before: the executor handed a claimed workflow run to the engine with no budget check |
| `WfCallEnd` | the end of a call that still holds its claim, with its charge |
| `WfCallLate` | the end of a call whose run was canceled or ended meanwhile |

| Configuration | Without the guard | Fails |
|---|---|---|
| `BudgetsWorkflow.cfg` | two workflow runs of two calls and a job run, budget 3, price 2, one sweeper | passes |
| `BudgetsBrokenWorkflowAdmit.cfg` (`WorkflowAdmits`) | a workflow call runs with nothing reserved | `NoOverspend` |
| `BudgetsBrokenWorkflowSettle.cfg` (`CallSettles`) | a call is in the ledger and still reserved | `CallSettledOnce` |
| `BudgetsBrokenWorkflowHold.cfg` (`HoldKeepsRow`) | a held workflow run is paused with no open hold, so no release finds it | `HeldRunKept` |

## What the guards are for

| Configuration | Without the guard | Fails |
|---|---|---|
| `BudgetsBroken.cfg` (`AtomicReserve`) | two claims read the same room | `NoOverspend` |
| `BudgetsBrokenSettle.cfg` (`AtomicSettle`) | a settled cost is also still reserved | `CountedOnce` |
| `BudgetsBrokenDelete.cfg` (`DeleteDecrements`) | a deleted reservation stays on the counter | `CountedOnce` |
| `BudgetsBrokenSeed.cfg` (`SeedLock`) | a cost written while the row is seeded is lost from it | `CountedOnce` |
| `BudgetsBrokenFinishing.cfg` (`CountFinishing`) | a run that ended frees its room before its cost lands | `NoOverspend` |
| `BudgetsBrokenRelease.cfg` (`ReleaseCas`) | a hold is released twice | `ReleasedOnce` |
| `BudgetsBrokenPersonPause.cfg` (`HoldNamesClaim`) | the open hold of a resumed run takes a later pause by a person for its own, and a sweep queues the run | `PersonPauseKept` |
| `BudgetsBrokenHeldPause.cfg` (`PauseEndsHold`) | a person pauses a run that the budget holds, nothing is stored, and a sweep queues the run | `PersonPauseKept` |
| `BudgetsBrokenFailOpen.cfg` (`FailClosed`) | a run whose check failed is called with nothing reserved | `NoOverspend` |

## Bounds and assumptions

`Budgets.cfg`: 3 runs of price 2 against a budget of 3, 2 releasing processes, 1 crashed or
stalled holder, 1 cancel, 1 approval, 1 raise, 1 ordinary resume, 1 reseed, no failed check.
`BudgetsFailedCheck.cfg` adds 1 failed check, with 1 releasing process, no ordinary resume and no
reseed. `BudgetsPersonPause.cfg` adds 1 pause by a person, with 2 runs and 1 releasing process. The hold's pause does
not change the claim generation in the model, where the code raises it: the model tells fewer pauses apart.

- A finished run's reservation counts for a grace period (`usage.BudgetCostGrace`). The model
  assumes a cost write that is coming lands inside it.
- The model has one budget. With an organization and a project budget, one statement takes both
  admission locks, organization first, before any write, and one statement writes both or neither.
  The lock order is not modeled.
- The counter is one number here. In the code it is the counter row plus the sum of the budget's
  shard rows (migration `000059`), which a statement reads as one snapshot, so a claim that holds
  the admission lock sees every reservation and cost committed before it. A cost that used up a
  budget reads its counters before the costs that commit beside it, so announcing the breach can
  wait for the next cost; the model announces nothing. `internal/usage/budget_counters_integration_test.go`
  holds the claims and the settles of one budget against its limit with the real rows.
- The model has one window. A new window starts from its own ledger rows; reservations still
  count against it until they settle or expire.
- The model has no time: a run queued again after a failed check may be claimed at once. The
  growing delay `deferRun` sets between those claims only removes behaviors the model allows.
- Cost a running run reports about itself is not modeled. Nothing reserves it, so it can take a
  day or month budget past its limit by what the running runs report. It adds to `spent` through
  the same `SettleCost`.
- A run's price is fixed. Reserving less than a run later costs would raise the bound by the
  difference.

## Run moves

`RunMovesLegal` checks every step of the run state against the move table of `internal/domain`, taken from [RunFSM](../common/README.md). `state` takes `queued`, `running`, `paused` and `canceled` as they are and `done` for `completed`, `failed`, `dead_letter` or `timed_out`.
