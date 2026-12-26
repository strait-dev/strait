# Dead-letter trim

A model of one job's dead-letter queue under `drop_oldest`, with movers that dead-letter runs and
hide the oldest past the cap, and can be killed between any two statements.

## Promise

No committed state holds more than the cap, and the trim hides no more than the cap needs.

## Run it

From `apps/strait`:

```sh
npx everystate specs/deadletter-trim/DeadLetterTrim.tla                                                                    # passes
npx everystate -config specs/deadletter-trim/DeadLetterTrimBroken.cfg specs/deadletter-trim/DeadLetterTrim.tla       # must fail on WithinCap
```

## What each action stands for

All four are statements of one implicit transaction that `Queries.MoveRuns`
(`internal/store/run_move_batch.go`) sends in one round trip.

| Action | Code |
|---|---|
| `Move` | the batch move statement. |
| `Lock` | the advisory lock of each project that is about to be trimmed, taken in key order. |
| `Trim` | the trim statement, whose snapshot is taken after the lock and so sees every earlier trim. |
| `Commit` | the end of the implicit transaction. |
| `Crash` | SIGKILL of the engine; Postgres rolls the transaction back. |

## What the guards are for

| Constant | Without the guard | Configuration |
|---|---|---|
| `SameTransaction` | a kill between the move and the trim leaves the queue over its cap | `DeadLetterTrimBroken.cfg` |
| `ScopeLock` | two movers count without seeing each other, both find room, and the queue passes its cap | `DeadLetterTrimBrokenUnlocked.cfg` |

## Left out

The project cap and several jobs: `internal/store/dlq_trim_integration_test.go` compares the
statement with the one-at-a-time rule. A job's first dead letter has no older one to hide, so it
can pass a full project cap, as the one-at-a-time rule also does.
