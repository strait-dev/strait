# Replays under retention

## Promise

A dead letter is replayed from the dead letter queue at most once, also when the project keeps dead letters longer
than other finished runs. A run that finished is still deleted in the end, and moves only along the table of
`internal/domain`.

The original of a replay is never written. The queue is the dead letters that no run names in `replay_of_run_id`
(`DeadLetterQueuedSQL`), so the replay is the only record that the original was replayed. Retention therefore keeps a
replay as long as its original exists.

## What each action stands for

| Action | Code |
|---|---|
| `Replay` | `store.Queries.ReplayDeadLetter`: under the lock of the original, refused when a run names it |
| `Finish` | the replay reaches a final state; it may be a dead letter, which can be replayed in turn |
| `Delete` | `store.Queries.DeleteRetainedRuns`, with the age for dead letters and the one for other runs |

## Run

From `apps/strait`: `scripts/check-specs.sh replay-retention`

| Configuration | What is different | Result |
|---|---|---|
| `ReplayRetention.cfg` | dead letters are kept longer than other runs | passes |
| `ReplayRetentionShortDeadLetters.cfg` | dead letters are kept shorter | passes |
| `ReplayRetentionBroken.cfg` | a replay is deleted by its own age alone | breaks `ReplayedOnce` |

`OldRunsGo` is checked under fair retention: a replay of a replay waits only for the run above it, so a chain goes one
link at a time.

## Bounds and limits

One dead letter, two replays of it and one replay of the first of them, over six ticks. The key window, the journal and
the other rules of retention are in [retention](../retention/README.md). The purge of one dead letter by an operator
(`store.Queries.PurgeDLQRun`) is not modelled: it deletes a run whatever names it or is named by it.

## Run moves

`RunMovesLegal` checks each move against [RunFSM](../common/README.md).
