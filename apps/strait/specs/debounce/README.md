# Debounce pending rows

## Promise

The newest accepted trigger of a debounce key is pending, has been handed to a firing, or was
dropped because its row was long past its fire time, and the sweep removes no other row.

## What each action stands for

| Action | Code |
|---|---|
| `Arrive`, `Update` | `store.UpsertDebouncePending` |
| `Claim` | `store.ClaimDueDebouncePending`, a read without a lock |
| `Fire` | `DebouncePoller.fireDebounce`, then `store.CompleteDebouncePending` |
| `Sweep` | the `debounce_pending` delete of `store.SweepStaleBuffers` |
| `Age` | time passing: the fire time arrives, then is a day past |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/debounce
everystate Debounce.tla                                          # exit 0
everystate -config DebounceBroken.cfg Debounce.tla               # exit 12, NewestTriggerKept
everystate -config DebounceBrokenNoRecheck.cfg Debounce.tla      # exit 12, SweepsOnlyStaleRows
everystate -config DebounceFindingRunPerRow.cfg Debounce.tla     # exit 12, EveryFiringStartsARun
```

The broken configurations remove one guard each:

- `DebounceBroken.cfg` upserts in two statements. The row is deleted between the conflict and the
  update, the update changes nothing, and the trigger is answered as accepted.
- `DebounceBrokenNoRecheck.cfg` deletes the row the sweep chose earlier without looking again. A
  trigger moves its fire time in between, and the sweep drops a fresh trigger.

## Finding

`DebounceFindingRunPerRow.cfg` is the code as it is. A trigger that arrives while its key's row is
firing keeps the row, and with it the row id that `newDebounceRun` uses as the run id. When the row
fires again the run already exists, so the poller takes the firing as done and deletes the row: the
newer trigger starts no run.

## Bounds and limits

One key and three triggers. Time is three ages, not a clock. The batch buffer is not modelled: its
rows are inserted once and only ever deleted, so the flusher and the sweep cannot both take one and
neither can lose an update.
