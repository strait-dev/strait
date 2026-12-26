# Worker result

## Promise

A customer worker answers a run, and the run may have been taken from it since: the reaper gave up the
attempt, a pipeline was paused and resumed, the engine shut down, or the run ended. The worker keeps its
answer and reports it on every new stream, to any gateway. Three parties apply a recorded answer: the
engine that waits for it, the gateway when no engine does, and the sweep when both are gone. A `gateway`
process has no executor and applies none: it records, and an engine or the sweep applies.

1. An answer to an old claim never moves the run (`OldAnswerNeverApplied`), also when the new claim is on the
   same attempt.
2. An answer moves the run at most once (`AnswerAppliedOnce`).
3. An answer that came after the run was canceled or timed out is kept beside the attempt it answers
   (`LateBesideItsAttempt`), and never moves the run as well (`LateIsNotApplied`).
4. Such an answer is kept once it reached a gateway of any kind (`LateAnswerIsKept`), unless the gateway dies
   before it recorded the answer. Once it is recorded it is kept whoever dies (`RecordedLateIsKept`).
5. No recorded answer is left lying, whoever died (`EveryAnswerSettles`).
6. Every move of the run is in the move table (`RunMovesLegal`).

## Where the code differs from the model

Two cases are not the model's:

- A task row of a server that did not write the claim holds none. Its answer is checked against the attempt of the run
  alone, which is `WorkerResultBrokenAttempt.cfg`, until the last such row is closed.
- The model gives up the task of a run that still runs under its claim in one case only: the last empty call of
  a lost worker (`GiveUpLast`), whose run the reaper ends later. An answer that comes in between finds its task
  given up under a running run and is not recorded; the worker reports it again once the run has ended. The
  code gives up such a task for a time limit too: the dispatch closes the task, and the executor ends the
  run a moment later. An answer that arrives between the two is dropped, by every kind of process. An answer that is stored before the wait ends wins, which is
  [stoppedcalls](../stoppedcalls/README.md).

Change this section with the code.

## What each action stands for

One claim of the run makes one worker task here, so both have the same number.

| Action | Code |
|---|---|
| `ClaimRun` | the executor's claim and `CreateWorkerTasks`. The claim is `WorkerCall.Claim` in the task's row |
| `Requeue` | the moves of a running run back to the queue. `requeueLostWorkerRunsSQL` and the reaper (`internal/scheduler/reaper.go`) spend the attempt; a pause and resume and `requeueWorkerModeRun` do not |
| `EndRun` | a cancel, a time limit, and the reaper on the last attempt |
| `GiveUpLast` | the disconnect sweep of a lost worker (`RequeueOpenWorkerTasks`, `requeueLostWorkerRunsSQL`) after a workflow call that saved nothing on the last attempt: the task is failed and the run stays running, for the reaper's `EndRun` |
| `CloseTask` | `CancelWorkerTask`, `CloseLostWorkerTask` |
| `StopWaiting` | the engine's `Send` returns because its call was ended |
| `Finish` | the worker sends `TaskResult` |
| `Break`, `Connect` | a new stream, whose registration reports the answers: `reconcileInFlightTasks` |
| `Record` | `RecordWorkerAnswer` or, for the answers of a project that arrive together, `RecordWorkerAnswers`, each of which takes an answer only while its task is open, and refuses one that names another claim. After it `RecordLateWorkerAnswer`, which takes the first answer to a task that was closed without one, once the run has ended. `finalizeStored` is the mover of a process with an executor |
| `SweepTask` | `RecoverLateResults`, over `ClaimRecoverableWorkerTaskResults` |
| `Read` | `FinalizeWorkerRunResult` loads the run and asks `SettleIgnoredWorkerAnswer` whether the claim still holds it |
| `Move` | the move `handleSuccess` or `handleFailure` makes, with the claim of the task in `WithRunClaim` |
| `Refused` | the claim does not hold the run, before the move or in it: `settleUnappliedResult` keeps a late answer beside the attempt of the task, and writes an event for any other |
| `KillEngine`, `KillGateway` | a killed process. Another one takes its place |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/workerresult
everystate WorkerResult.tla                                           # exit 0
everystate -config WorkerResultBroken.cfg WorkerResult.tla            # exit 12, OldAnswerNeverApplied
everystate -config WorkerResultBrokenTwice.cfg WorkerResult.tla       # exit 12, AnswerAppliedOnce
everystate -config WorkerResultBrokenAttempt.cfg WorkerResult.tla     # exit 12, OldAnswerNeverApplied
everystate -config WorkerResultBrokenEarlyCheck.cfg WorkerResult.tla  # exit 12, OldAnswerNeverApplied
everystate -config WorkerResultBrokenLate.cfg WorkerResult.tla        # exit 12, LateBesideItsAttempt
everystate -config WorkerResultBrokenSweep.cfg WorkerResult.tla       # exit 13, EveryAnswerSettles
everystate -config WorkerResultBrokenDrops.cfg WorkerResult.tla       # exit 13, LateAnswerIsKept
everystate -config WorkerResultLastAttempt.cfg WorkerResult.tla       # exit 0, the first claim is on the last attempt
```

The model has 1,538,131 distinct states, and 743,001 under `WorkerResultLastAttempt.cfg`, which starts the run
on its last attempt: `store_test.TestConform_LostWorkerWorkflowRun_WFL224` records the last empty call of a lost
worker under it, a `GiveUpLast`. Each broken configuration removes one rule:

- `WorkerResultBroken.cfg` does not check the claim. The answer of the first claim moves the run while the
  second claim runs it.
- `WorkerResultBrokenTwice.cfg` does not check it either. One mover applies a failure, which makes a retry,
  and a second mover applies the same failure to the retry.
- `WorkerResultBrokenAttempt.cfg` checks the attempt. A run that was paused and resumed is on the same one.
- `WorkerResultBrokenEarlyCheck.cfg` checks the claim when it reads the run and not in the move. The run is
  taken away between the two.
- `WorkerResultBrokenLate.cfg` keeps a late answer beside the last attempt of the run.
- `WorkerResultBrokenSweep.cfg` sweeps only answers of the current attempt of a running run. One that was
  recorded just before the run moved on is never closed.
- `WorkerResultBrokenDrops.cfg` drops an answer to a task that was given up. The run was canceled, the worker
  answers, and nobody ever sees the answer.

## Bounds and limits

One run of two claims and at most two attempts, two gateways, one connect after the first, and one kill.
A failure on the last claim ends the run, which stands in for a job with no attempts left.

- The answer that can do harm is one of an earlier claim, and two claims give one. A third is not checked.
- How a task reaches the worker, and that it does so once, is [gatewayroute](../gatewayroute/README.md). How a
  claim and its lease end is [claim](../claim/README.md).
- Times are left out. The reaper may act on a holder that is only slow, and the sweep on an answer whose mover
  is still at work, as both can in the code.
- A run that waits is left out. A wait releases the claim, so it fences an old answer like a requeue does.
- The answer a worker gives over HTTP with its run token is [runs](../runs/README.md).
