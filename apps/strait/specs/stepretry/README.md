# The retries of one step

A plain step (`step.run`) that fails and is tried again: the count of its tries, the delay, lost replies, calls that die,
and another branch that wakes the run during the delay.

## Promises

1. The saved tries never go above the policy, and the step runs at most once more for each call that died
   (`NeverAbovePolicy`).
2. A step gets every try of its policy (`EveryTryGiven`).
3. A try never starts before its delay is over (`DelayKept`), and the time of the next try moves only with a new try
   (`DelayStays`). No try starts after the window of the policy (`WindowKept`).
4. An error that must not be retried stops the step at once (`FatalStops`).
5. A run that sleeps during a delay has a timer that wakes it (`DelayEnds`), and the run ends (`Ends`).
6. Run and step take only legal moves (`RunMovesLegal`, `JournalMovesLegal`).

## Rules the code must follow

1. **The save of a failed try names its number**, which is the saved count plus one. If the row has that number already, the
   server changes nothing and returns the row. Without the number, a repeat after a lost reply uses up a try that never
   ran. "The first save wins" covers finished steps only: a row in `running` changes with each failure.
2. **The server decides.** In the statement that saves the failure it sets `failed` when this was the last try, when the
   error must not be retried, or when the next try would start after the window. Else it sets `running`, the count, and
   `next_try_at = now() + delay` by the clock of the database. The client sends the error and whether it can be retried.
   Each of the three ends is the server's own check: a client that alone stops at an error that must not be retried, or at
   the window, does not stop the next call of an older or another client.
3. **`next_try_at` is fixed by the save and goes out with the journal and with each reply.** A call never counts the delay
   again from its own start: after a kill the next call keeps the time the failure saved. The client treats a step before that time as blocked, for
   whatever reason the call started. A wake for branch A must not run branch B early.
4. **The timer is a row of the same transaction** as the failure. It wakes the run only if the run is `waiting`.
5. **The end of a call looks at `next_try_at`** under the lock of the run: when it has come, the run is `queued`. The client
   names the steps in their delay with the waits it is blocked on, see rule 13 of [workflowwait](../workflowwait/README.md).
6. **A saved failure is progress**: it sets the run's empty calls to 0, as any new row does. A run still ends, because the tries have a limit.
7. A try that dies with its call is **not** counted as a try of the step. It counts as an empty call of the run.

A delay of 0 needs no new call: the client may try again in the same call.

## What each action stands for

| Action | Code |
|---|---|
| `Claim`, `Crash`, `End` | the call of the run, see [workflowcall](../workflowcall/README.md) |
| `Try` | the client runs the customer's function: `workflowclient.Context.tryStep` |
| `Save`, `ReplyLost` | the save of the result or the failure, and one whose reply is lost: `workflows.Saver.Save`, where `Saver.decideTry` and `stepPolicy.Next` decide the next try, written by `store.Queries.SaveWorkflowSteps` |
| `AskSleep`, `Suspend` | the client asks to end the call (`callState.waitRetry`), and the server ends it (`decider.decideWaiting`, `store.Queries.EndWorkflowCall`) |
| `Fire`, `Wake`, `Tick` | the timer of the next try, the wake of another branch, the database clock |

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `StepRetry.cfg`, `StepRetryLive.cfg` | the design: 3 tries, a delay of 2, 3 faults, 2 other wakes | hold, 11,760 states |
| `StepRetryWindow.cfg` | 5 tries in a window of 3 | holds, 4,554 states |
| `StepRetryBroken.cfg` | the save does not name its try | breaks `EveryTryGiven` |
| `StepRetryBrokenNoDelay.cfg` | the time of the next try is not sent with the journal | breaks `DelayKept` |
| `StepRetryBrokenClientStops.cfg` | nothing on the server stops the step | breaks `NeverAbovePolicy` |
| `StepRetryBrokenLostTimer.cfg` | the timer is not saved with the failure | breaks `DelayEnds` |
| `StepRetryBrokenBlindSleep.cfg` | the end of a call does not look at the time | breaks `DelayEnds` |
| `StepRetryBrokenFatalRetried.cfg` | the server retries an error that must not be retried | breaks `FatalStops` |
| `StepRetryBrokenNoWindow.cfg` | the server does not compare the next try with the window | breaks `WindowKept` |
| `StepRetryBrokenDelayFromCall.cfg` | each call counts the delay from its own start | breaks `DelayStays` |

## Left out

Jitter and a delay that grows change the number `Delay`, not the order of the steps. Two calls at once are the subject of
[workflowcall](../workflowcall/README.md).

## Run

```sh
cd apps/strait
scripts/check-specs.sh stepretry
```
