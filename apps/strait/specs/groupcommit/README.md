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
5. An item that is refused does not fail the others of its batch (`RefusalIsAlone`).
6. A batch saves all items that are not refused, or none of them, also when the process dies (`AllOrNone`).
7. An answer names the row that is saved, also when one item is sent twice, in one batch or in two (`AnswerIsSaved`).
8. The journal of a run never holds more than `max_steps` rows, also when several saves of the run share a statement
   (`StepsBounded`). The code broke this one until the fix in Findings.

## Rules the save of a step must follow

Promises 5 to 8 are for the step saves of P5-20: `store.SaveWorkflowSteps`, `workflowSaveRounds`,
`workflowSaveSQL` and `workflows.Saver.Save`. `workflows.TestConform_SaverStepCap` runs three saves through the
Saver's group against `GroupCommitSaver.cfg`.

1. **A refusal is an answer of the statement**, one per item (`claim_lost`, `code_changed`, over a limit). It is never an SQL error. An error
   fails the whole statement, so everything that can fail for one item, such as bad JSON, a key that is too long or a value that is too large, is checked
   before the item joins the group.
2. **One statement for each round.** The code splits a batch into rounds in which no step occurs twice
   (workflowSaveRounds) and runs one statement for each, not one transaction for the batch. Only a save sent again
   while its first send is in the group goes to a later round, and its row is the one of the first, so the batch
   still saves every item or none (`AllOrNone` is by row). A statement locks the attempts in the order of their run
   ids, not in the order they came. When the group fails, workflows.Saver.Save sends the save again alone.
3. **Answer with the saved row.** `INSERT ... ON CONFLICT DO NOTHING` returns no row for an item that is saved already, and a
   read in the same statement cannot see a row that another transaction committed while this one waited for the lock. Such
   an item is read again in a second statement. Only a repeated save pays for it. The code uses `ON CONFLICT DO
   UPDATE`, which locks and returns the committed row, so the answer needs no second statement. What a save is
   judged by (met, the rows of the journal, which steps are new) is read by `workflow_journal_counts`, a VOLATILE
   function the statement calls once it holds the attempt: its query takes a snapshot after the lock wait, so it
   holds the rows another save of the same call committed while this one waited. Since migration 995000 it reads
   in three statements, each with a snapshot of its own after the lock: the new keys, then the rows of the journal
   only when a key is new, then the rows of other claims only for the first save of a call. Every writer of
   journal rows holds the attempt, so the three see the same rows.
4. The same key twice in one batch is one row, and both callers get it. `ON CONFLICT DO UPDATE` fails when one
   statement touches a row twice, which the rounds of rule 2 prevent; the code needs DO UPDATE for the next try of a step.
5. An error says nothing about the commit: the items may be saved. The client sends the save again.
6. The open of a wait never joins a group of plain saves, see [workflowwaitlocks](../workflowwaitlocks/README.md).
7. **Count the new rows of the statement.** max_steps is checked against the journal plus the new rows of the saves
   of the same run before this one in the statement, not against the journal alone.

## What each action stands for

| Action | Code |
|---|---|
| `Leave` | `Group.Add` with a context that has ended: it joins nothing |
| `Join` | `Group.join`, under the lock: the last batch that waits while it has room, else a new one |
| `Start` | `Group.run` of the first caller, once `turn` is closed |
| `Return` | the commit of the statement, and the end of `do`: an answer for each item, an error, a panic, or the end of `doTimeout` |
| `Pass` | `Group.next`, which runs in a `defer`, then the close of `done` |
| `Answer` | the rest of `Group.Add` |
| `Over` in `Return` | the judged step of workflowSaveSQL: too_many_steps when the journal and the new rows pass max_steps |

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `GroupCommit.cfg` | the code, with one refused item and one sent twice | holds |
| `GroupCommitMore.cfg` | five callers, no refusal | holds |
| `GroupCommitNoFaults.cfg` | five callers, and no statement fails | holds, 97,912 states |
| `GroupCommitBroken.cfg` | the turn is passed on after `do` without a `defer` | breaks `EveryCallerReturns`: one panic stops every later call |
| `GroupCommitBrokenOpenTurn.cfg` | a batch takes callers after it got its turn | breaks `InOneBatch`: the statement runs without the item |
| `GroupCommitBrokenNewest.cfg` | the newest batch goes first | breaks `InOrder`, and the oldest callers wait longest |
| `GroupCommitBrokenFirstAnswer.cfg` | a caller reads the first answer of its batch | breaks `AnswerIsOwn` |
| `GroupCommitBrokenRefusalFails.cfg` | a refusal is an error of the statement | breaks `RefusalIsAlone` |
| `GroupCommitBrokenTwoCommits.cfg` | the items commit one by one | breaks `AllOrNone` |
| `GroupCommitBrokenOwnRow.cfg` | a repeated save is answered with what the caller sent | breaks `AnswerIsSaved` |
| `GroupCommitBrokenStepCap.cfg` | the code before the fix: each save of a statement judged alone, three saves of one run, max_steps 1 | breaks `StepsBounded` |
| `GroupCommitStepCap.cfg` | the code: the new rows of earlier saves in the statement count | holds, 4,190 states |
| `GroupCommitSaver.cfg` | the run of `TestConform_SaverStepCap`: a refused save holds the turn, two saves of one run with max_steps 1 follow | holds |

## Findings

`GroupCommitBrokenStepCap.cfg`, in the code's words: a run has max_steps 1 and an empty journal. Two branches of
one call save steps b and c, and both saves join one group and one round. workflowSaveSQL judged each save against
the journal as it was before the statement: 0 rows plus 1 new row is not over 1, for each. Both were saved, and the
journal held 2 rows. Fixed: the `judged` part of workflowSaveSQL adds, for each save, the new rows of the saves of
the same run before it in the round (a window sum). A save refused as over the limit still counts for the saves
after it, as `Earlier` in the model does: a refusal too many, never a row too many. Test:
`workflows.TestConform_SaverStepCap`.

## Bounds and limits

Four or five callers with one item each, and batches of 2 for the 128 of the code: enough for one batch that runs, one
that is full and one that forms. `max_steps` is 9 except in the step cap configurations, where it is 1 with three
callers, all saves of one run.

- A panic of `do` goes on in the first caller of the batch, which the model ends like the others.
- A statement that ignores its context holds the turn for as long as it runs. The model has every statement end,
  which `doTimeout` is there for.
- What a caller does when its answer is lost is its own business. The model has the commit happen or not.

## Run

```sh
cd apps/strait/specs/groupcommit
everystate GroupCommit.tla                                   # exit 0
everystate -config GroupCommitBroken.cfg GroupCommit.tla     # exit 13, EveryCallerReturns
```
