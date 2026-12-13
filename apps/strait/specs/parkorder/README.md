# Park locks across statements

A model of the park locks of two jobs: transactions that free a slot of each job in separate
statements, in either order, the claim's park, which locks its jobs in id order, and the
ready-run reconciler.

A release runs in the transaction that frees the slot and keeps the job's park lock until it
commits. One statement locks its jobs in id order, but a transaction of several statements locks
them in the order it frees slots, so two of them can each wait for the other.

## Promises

- No transaction waits, through others, for itself.
- A parked run does not stay beside a free slot once the transactions are over.

## Run it

From `apps/strait`:

```sh
npx everystate -workers auto specs/parkorder/ParkOrder.tla    # passes
```

`ParkOrderBroken.cfg` waits for every lock and fails on `NoDeadlock`.
`ParkOrderBrokenNoReconciler.cfg` takes away the reconciler and fails on `NothingStranded`: a
release passed over is its to make.

## What each action stands for

| Action | Code |
|---|---|
| `Take` by `up` or `down` | `queue_release_parked` (migration `000028_gated_runs`), run by the triggers of `run_slots` and `jobs`. |
| `Take` by `parker` | `pgQueLockParkingJobsSQL` in `internal/queue/pgque_claim.go`. |
| `Skip` | `queue_release_parked` finding a lock below one it holds taken (`pg_try_advisory_xact_lock`). |
| `Commit` | the end of the transaction, which drops its advisory locks. |
| `Reconcile` | `releaseParkedRunsSQL` in `internal/queue/pgque_ready.go`. |

## Bounds

2 jobs, 3 transactions, 2 parked runs per job.

## What it leaves out

Which parked runs a release picks, and the claim lock the park takes first, which no release
takes.
