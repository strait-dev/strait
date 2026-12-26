# Batched run moves

A model of the completion coalescer of one engine process, the batch statement it flushes
through, and the reaper's batch over the same runs.

## Promise

Every completion handed to the coalescer is applied exactly once or reported to its caller as
failed. One whose claim still holds the run ends the run in the end, though the connection breaks or the database
refuses its value, unless the process is gone. A stale claim generation never moves a run. A kill in the middle of a batch loses no
acknowledged completion, a graceful exit loses nothing the coalescer held, and the delivery of a job's webhook
commits with the end of its run, once, whoever ends it.

## Run it

From `apps/strait`:

```sh
npx everystate -workers auto specs/moves/Moves.tla                                           # passes
npx everystate -workers auto -config specs/moves/MovesPoison.cfg specs/moves/Moves.tla      # passes
npx everystate -workers auto -config specs/moves/MovesBroken.cfg specs/moves/Moves.tla      # must fail on AckedIsApplied
```

## What each action stands for

| Action | Code |
|---|---|
| `Submit` | `completionCoalescer.submit` (`internal/worker/completion_coalescer.go`): joins the open batch of its scope under the mutex; the first one in leads it. Batches of two scopes are two groups, which the model has as two flushes. |
| `Take` | the leader of `completionCoalescer.lead` closes the batch: at once when no other write is under way, else when its window ends, it is full, or shutdown cut the window. |
| `Flush` | `Queries.MoveRuns` (`internal/store/run_move_batch.go`): one statement whose rows each check state and claim generation, with the delivery rows of the runs it ended (`runJobWebhookEffect`). |
| `FlushPoisoned` | the same statement failing on a value Postgres refuses; `completionCoalescer.apply` then applies the rows one at a time. The holder of the value fails its attempt with an error text in its place (`Executor.settleAnswer`, `Executor.applyWorkerRunResult`). |
| `LoseStatement` | the connection breaks before the server read the statement; `Executor.retryRunWrite` reports again. |
| `LoseAck` | the statement commits and the connection breaks before the answer; `Executor.retryRunWrite` reports again. |
| `AnswerMoved` | the leader hands each waiter its result. |
| `Explain` | `Queries.answerRefusedMoves`: reads the refused runs, and tells a repeat of a move under the same claim from a lost one. It writes no delivery: the end did. |
| `SdkComplete` | the SDK `complete` call (`internal/rest/sdk_terminal.go`), which ends the run through `Queries.moveRun` and writes the delivery in its statement. It stands for every other end: a cancel, an expiry, a timeout. |
| `ReapScan`, `ReapBatch` | `Reaper.reapStale` (`internal/scheduler/reaper.go`): one scan, then one `Queries.MoveRuns` that checks every row's generation again; `Reaper.moveRuns` writes the rows alone when the statement fails. |
| `Claim` | the next claim of a requeued run (modelled in full by [claim](../claim/README.md)). |
| `Crash` | SIGKILL. The coalescer is memory; committed statements stay. |
| `BeginShutdown`, `Exit` | `Executor.Drain`: the coalescer stops holding batches before the pool drains, and `Executor.Shutdown` waits for every batch to be answered. |

## What the guards are for

| Constant | Without the guard | Configuration |
|---|---|---|
| `AckAfterCommit` | a waiter is told its run completed before it did (`AckedIsApplied`) | `MovesBroken.cfg` |
| `FencePerRow` | a result of a lost claim moves the run (`StaleNeverMoves`) | `MovesBrokenFence.cfg` |
| `PerRowResult` | one run that left `running` fails every completion beside it (`NoCollateral`) | `MovesBrokenBatchResult.cfg` |
| `IsolateErrors` | one value Postgres refuses fails every completion beside it (`NoCollateral`) | `MovesBrokenPoison.cfg` |
| `EveryEndDelivers` | a run that another statement than the batch ended sends no webhook (`EndHasDelivery`) | `MovesBrokenEnd.cfg` |
| `RetryLost` | a broken connection drops the completion and the run waits for the reaper (`ReportedIsWritten`) | `MovesBrokenLostConnection.cfg` |
| `EndWithoutValue` | a value Postgres refuses each time leaves the run running (`ReportedIsWritten`) | `MovesBrokenRefusedValue.cfg` |
| `FlushOnShutdown` | the process exits with completions still in the coalescer (`ExitLosesNothing`) | `MovesBrokenShutdown.cfg` |

## Bounds

`Moves.cfg`: 2 runs, 2 claims each, 1 reaper requeue, 1 SDK complete, 1 crash, 1 broken
connection (85,898 distinct states). `MovesPoison.cfg` adds one completion Postgres refuses.

## What the model leaves out

One engine process: a second one adds only more stale writers, which the SDK and the reaper
stand for. The retry of a lost report has no time limit here; the code stops after two
minutes and leaves the run to the reaper. The reaper's silence fence (the heartbeat it saw) is modelled by
[claim](../claim/README.md). Batch size and the window length are not modelled: `Take` may take
any non-empty set of pending completions. Subscription deliveries are
the relay's ([outbox](../outbox/README.md)).

## Run moves

`RunMovesLegal` checks every step of the run state against the move table of `internal/domain`, taken from [RunFSM](../common/README.md). `st` takes `running` and `queued` as they are and `done` for `completed`, `failed` or `dead_letter`.
