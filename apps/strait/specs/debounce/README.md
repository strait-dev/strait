# Debounce pending rows

## Promise

The newest accepted trigger of a debounce key is pending, has been handed to a firing, or was
dropped because its row was long past its fire time, and the sweep removes no other row. Every
firing starts a run: a trigger that arrives during one waits for it and starts the next window.

## What each action stands for

| Action | Code |
|---|---|
| `Arrive`, `Update` | `store.UpsertDebouncePending` |
| `Claim` | `store.ClaimDueDebouncePendingInTx`, which locks the row |
| `Fire` | `DebouncePoller.fireDue`: the run and `store.CompleteDebouncePendingInTx` in one transaction |
| `Abort` | the rollback of that transaction, on an error or a dead process |
| `Sweep` | the `debounce_pending` delete of `store.SweepStaleBuffers`, which records a `trigger.rejected` event in its transaction |
| `Age` | time passing: the fire time arrives, then is a day past |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/debounce
everystate Debounce.tla                                          # exit 0
everystate -config DebounceBroken.cfg Debounce.tla               # exit 12, NewestTriggerKept
everystate -config DebounceBrokenNoRecheck.cfg Debounce.tla      # exit 12, SweepsOnlyStaleRows
```

The broken configurations remove one guard each:

- `DebounceBroken.cfg` upserts in two statements. The row is deleted between the conflict and the
  update, the update changes nothing, and the trigger is answered as accepted.
- `DebounceBrokenNoRecheck.cfg` deletes the row the sweep chose earlier without looking again. A
  trigger moves its fire time in between, and the sweep drops a fresh trigger.

## Bounds and limits

One key and three triggers. Time is three ages, not a clock. The batch buffer has a model of
its own ([batch-flush](../batch-flush/README.md)). Its sweep is not modelled: its rows are inserted
once and only ever deleted, so the flusher and the sweep cannot both take one.
