# The undo of a pipeline run

A pipeline run fails, times out or is canceled while some of its steps are done and some still run. A linked undo run takes
the work back in reverse order. Cancels, kills, a step whose answer is lost, an undo step that fails, and a retry of the pipeline
happen at any point. Steps 2 and 3 of the model depend on step 1.

The model came before the code (P5-18). Ticket P5-12 fills in the Go names.

## Promises

1. When the undo run completes, none of the old run's work is left (`NothingLeft`).
2. A step is undone after every step that depends on it (`ReverseOrder`). Steps that do not depend on each other may be undone side by side.
3. An undo step that ended is never run again (`EachOnce`), and one that fails for good does not stop the others
   (`EachHasItsTurn`).
4. A cancel during the undo does not lose it (`CancelKeepsUndo`).
5. The undo never takes back the work of a retry (`RetryKeepsItsWork`).
6. Every run that failed or was canceled has its undo, to the end (`UndoEnds`).

## Rules the code must follow

1. **The undo run is a run of its own**, linked to the pipeline run, unique for it, and created in the transaction that ends it. It starts as
   `scheduled`, as the cleanup run of a workflow does. The pipeline run keeps its final state.
2. **It starts when no step of the run is under way:** each step job has ended, or its lease ran out. The plan is made then, not at the end of the run. The
   answer of a job that comes in between is saved on its step row, and is part of the plan.
3. **A step that started and never answered is undone too**, with no output. Its work may be in the world. So the docs must say
   that an undo step has to work when there is nothing to undo.
4. The order comes from the dependencies, backwards. An undo step starts when the undo steps of all steps that depend on it have ended.
5. Each undo step is a row with `phase = 'undo'`, its own tries and one key. One that fails for good is saved as `failed`, the
   others go on, and the undo run ends `failed`.
6. **A cancel of the pipeline run during the undo changes nothing** (the run is final), and a cancel of an undo run is refused with a
   typed error. The deadline and the queue limits of the pipeline do not apply to it.
7. **A retry or replay waits for the undo of the old run.** The new linked run is created at once and held until the undo run is final. Started before that, the
   undo would take back the new work, because both use the same names in the world.

## Where the design was not complete

- specs.md says "each once". A kill in the middle of an undo step runs it again with the same key, as for every step. `EachOnce`
  is about the ones that are saved.
- Rules 2, 3 and 7 are in no plan file. Today `BuildCompensationPlan` takes completed steps only, and nothing holds a retry.
- It is open whether a failure starts the undo by itself (PIPE-Q11). The model starts it at every end that is not `completed`.

## What each action stands for

| Action | Code to write |
|---|---|
| `Start`, `Act`, `Reply`, `Lost` | a step job starts, does its work, answers, or loses its lease |
| `End`, `Complete` | the moves that end the pipeline run |
| `CreateLater`, `CreateLost`, `CancelUndo` | only in Broken configurations: the undo run in a later transaction, and a cancel that stops it |
| `Release`, `Claim`, `Finish`, `Crash` | the undo run becomes due, is claimed, ends, or loses its engine |
| `Begin`, `Undone`, `Fails` | one undo step |
| `Retry`, `NewStarts`, `NewActs` | the retry of the pipeline and its work |

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `Undo.cfg`, `UndoLive.cfg` | the rules: 3 steps, 2 faults, one retry | hold, 5,316 states |
| `UndoBroken.cfg` | the undo run is created after the commit | breaks `UndoEnds` |
| `UndoBrokenBesideSteps.cfg` | the undo starts while a step still runs | breaks `NothingLeft` |
| `UndoBrokenUnknown.cfg` | only completed steps are undone | breaks `NothingLeft` |
| `UndoBrokenOrder.cfg` | any order | breaks `ReverseOrder` |
| `UndoBrokenNotSaved.cfg` | an undo step that ended is not saved | breaks `EachOnce` |
| `UndoBrokenStopAtFailure.cfg` | a failed undo step stops the rest | breaks `EachHasItsTurn` |
| `UndoBrokenCancel.cfg` | a cancel stops the undo | breaks `CancelKeepsUndo` |
| `UndoBrokenRetry.cfg` | a retry starts at once | breaks `RetryKeepsItsWork` |

## Left out

A job that goes on after its lease ran out can do its work after its undo. Sub-pipelines have an undo of their own and are not modeled.

## Run

```sh
cd apps/strait
scripts/check-specs.sh undo
```
