# groupcommit

Groupcommit turns the calls that arrive together into one database statement. `workers` uses it for the
rows of worker tasks and for what an engine reads of the fleet, `worker` for the records it writes
right before a call, and `workflows` for the saves of steps.

## Interface

- `New(do) *Group[In, Out]`: `do` carries out a batch in one statement and answers each item, in order.
- `NewLimited(do, Limits[In]) *Group[In, Out]`: the same within limits: `Gap` after a statement of more than
  one item, `Size` and `MaxBytes` of a statement, `Key` for turns of the tenants when a statement is full, and
  `MaxQueue` and `MaxQueueBytes` of the queue, and `MaxKeyQueue` and `MaxKeyQueueBytes`, the share of the
  queue one key may hold. The zero `Limits` is `New`.
- `ErrBusy`: the queue was full and nothing was carried out; the caller sends the item again later.
- `Group.Add(ctx, item) (Out, error)`: carries out `item` with the batch it joins and returns its own
  answer. An error is the batch's and says nothing about the item, so the caller decides whether to try
  it alone.
- `Group.Waiting()`: how many items wait in the queue. Tests hold a statement with it until a queue has formed.
- `MaxBatch`: the most items of one statement.

## Hides

Which caller runs the statement, how a batch is taken from the queue, and the gap.

## Seams

None. `do` is the caller's statement.

## Edges

Imports only the standard library. Imported by `worker`, `workers` and `workflows`.

## Data

None.

## How it works

1. A call that finds no statement under way leads one at once.
2. The calls that arrive meanwhile wait in the queue, oldest first. A call that finds the queue full, or its
   key at its share of the queue, gets `ErrBusy` at once, so one tenant cannot fill the queue for the others.
3. When a statement ends, the oldest call of the queue leads the next. After a statement of more than one item
   it first waits out `Gap` from the start of that statement, so the saves that arrive meanwhile share the next
   commit. The timer, the end of its own context, or a queue that holds a full statement ends the gap.
4. The leader takes its batch from the queue: everything when it fits, else by turns of the keys in the order
   of their oldest call (the first call of each key, then the second of each, and so on), up to `MaxBatch`
   items and before an item that would pass `MaxBytes`. The leader is the oldest call, so it is always in it.
   There is no goroutine; the only timer is the gap's.

## Invariants and gotchas

- A call waits for company only in the gap, which `Gap` bounds, and otherwise for the statement ahead of it.
  So `do` must not wait long for a lock (`NOWAIT`): one locked row would hold back every call behind it.
- A lone call after a quiet moment, or after a statement of one item, never waits: the gap follows only a
  statement of more than one item.
- A caller whose context ends before it joins does nothing. After that its item is carried out whatever
  happens to its context, because others share the statement, which has 30 seconds.
- After a panic or a short answer of `do` every caller of the batch gets an error, and the next batch
  runs.
- The audit group of `workers`, the usage meter of `usage` and the completion batches of `worker` gather
  their items by rules of their own and do not use it.

## Testing

Unit tests, and `BenchmarkGroupSteady` for the gap. The statements are tested where they are used. The model
is `specs/groupcommit`.

## Changing it

A new import needs `internal/depguardcheck`.
