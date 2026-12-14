# Group commit

`internal/groupcommit` turns the calls that arrive together into one statement. The worker plane writes its
rows, moves and answers through it, so a lost turn there would stop every call of a process.

## Promises

1. An item is in one batch, and the statement of the batch has it from its start (`InOneBatch`).
2. A caller gets the answer to its own item (`AnswerIsOwn`).
3. One statement is under way at a time (`OneStatement`), of at most `MaxBatch` items (`BatchIsBounded`), and the
   statements run in the order their batches were made (`InOrder`).
4. Every caller that joined a batch returns, also behind a batch that failed, panicked, ran out of time or
   answered too few items (`EveryCallerReturns`).

## What each action stands for

| Action | Code |
|---|---|
| `Leave` | `Group.Add` with a context that has ended: it joins nothing |
| `Join` | `Group.join`, under the lock: the last batch that waits while it has room, else a new one |
| `Start` | `Group.run` of the first caller, once `turn` is closed |
| `Return` | the end of `do`: an answer for each item, an error, a panic, or the end of `doTimeout` |
| `Pass` | `Group.next`, which runs in a `defer`, then the close of `done` |
| `Answer` | the rest of `Group.Add` |

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `GroupCommit.cfg` | the code | holds, 1,003,392 distinct states |
| `GroupCommitBroken.cfg` | the turn is passed on after `do` without a `defer` | breaks `EveryCallerReturns`: one panic stops every later call |
| `GroupCommitBrokenOpenTurn.cfg` | a batch takes callers after it got its turn | breaks `InOneBatch`: the statement runs without the item |
| `GroupCommitBrokenNewest.cfg` | the newest batch goes first | breaks `InOrder`, and the oldest callers wait longest |
| `GroupCommitBrokenFirstAnswer.cfg` | a caller reads the first answer of its batch | breaks `AnswerIsOwn` |

## Bounds and limits

Five callers with one item each, and batches of 2 for the 128 of the code: enough for one batch that runs, one
that is full and one that forms.

- A panic of `do` goes on in the first caller of the batch, which the model ends like the others.
- A statement that ignores its context holds the turn for as long as it runs. The model has every statement end,
  which `doTimeout` is there for.
- What a statement does when its answer is lost is the business of each `do`.

## Run

```sh
cd apps/strait/specs/groupcommit
everystate GroupCommit.tla                                   # exit 0
everystate -config GroupCommitBroken.cfg GroupCommit.tla     # exit 13, EveryCallerReturns
```
