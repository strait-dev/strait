# groupcommit

Groupcommit turns the calls that arrive together into one database statement. `workers` uses it for the
rows of worker tasks and for what an engine reads of the fleet, and `worker` for the records it writes
right before a call.

## Interface

- `New(do) *Group[In, Out]`: `do` carries out a batch in one statement and answers each item, in order.
- `Group.Add(ctx, item) (Out, error)`: carries out `item` with the batch it joins and returns its own
  answer. An error is the batch's and says nothing about the item, so the caller decides whether to try
  it alone.
- `Group.Waiting()`: how many items wait for the statement under way. Tests hold a statement with it
  until a batch has formed.
- `MaxBatch`: the most items of one statement.

## Hides

Which caller runs the statement, and how the batches take turns.

## Seams

None. `do` is the caller's statement.

## Edges

Imports only the standard library. Imported by `worker`, `workers` and `workflows`.

## Data

None.

## How it works

1. A call that finds no statement under way runs its own at once.
2. The calls that arrive meanwhile form the next batch, in order. A full batch starts another.
3. The first caller of a batch runs its statement when the one ahead is done. There is no goroutine and
   no timer.

## Invariants and gotchas

- No call waits for company, only for the statement ahead of it. So `do` must not wait for a lock
  (`NOWAIT`): one locked row would hold back every call behind it.
- A caller whose context ends before it joins does nothing. After that its item is carried out whatever
  happens to its context, because others share the statement, which has 30 seconds.
- After a panic or a short answer of `do` every caller of the batch gets an error, and the next batch
  runs.
- The audit group of `workers`, the usage meter of `usage` and the completion batches of `worker` gather
  their items by rules of their own and do not use it.

## Testing

Unit tests only. The statements are tested where they are used.

## Changing it

A new import needs `internal/depguardcheck`.
