# One consumer, several processes

A model of processes receiving ready events under one PgQue consumer name: the lock on the
subscription row, the statement that joins the row to the tick its cursor names, and the commit
that moves the cursor.

PgQue's `next_batch_custom` locks the row (`FOR UPDATE OF s`) in the statement that joins it to
the tick. PostgreSQL rechecks a row it waited for against the other rows the statement had already
read, so when the cursor moved meanwhile the new row joins no tick, and the function raises
`PgQ corruption: ... does not see tick <NULL>`.

## Promise

No receive reports a corrupt queue, however the processes' receives and acks interleave.

## Run it

From `apps/strait`:

```sh
npx everystate -workers auto specs/sharedconsumer/SharedConsumer.tla    # passes
```

`SharedConsumerBroken.cfg` takes away the lock before the join and fails on `NoCorruption`.

## What each action stands for

| Action | Code |
|---|---|
| `Start`, `Lock` | `queue_receive` (migration `000001_extensions_pgque`): its first statement locks the subscription row. |
| `Join` | `pgque.next_batch_custom`, called by `pgque.receive` inside `queue_receive`, in a statement that starts after the lock. |
| `Commit` | the end of the receive's transaction, or of the `pgque.ack` that moves the cursor. |

## Bounds

3 processes, 3 ticks.

## What it leaves out

The batch itself and its events, which [returnbatch](../returnbatch/README.md) covers. Processes that
receive before the cursor moves hold the same batch, and their claims compete run by run
(`PgQueQueue.claimBatch`): the one that loses goes on with its next slice and returns nothing, and each
acks only after it accounted for every event. Ticks
deleted by table rotation: rotation keeps the tick of the slowest consumer.
